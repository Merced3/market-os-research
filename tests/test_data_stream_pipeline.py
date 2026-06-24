from __future__ import annotations

import asyncio
from pathlib import Path
import sys
from typing import Any, AsyncIterator, Mapping
import unittest


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_processors import (  # noqa: E402
    cumulative_bucketing_processor,
    delta_threshold_processor,
    information_entropy_processor,
)
from data_stream import (  # noqa: E402
    BaseTradeStreamer,
    STANDARD_TICK_KEYS,
    TickDeque,
    ingest_trade_stream,
    process_queue_stub,
)


class MockGenericProvider(BaseTradeStreamer):
    """Provider-neutral mock that emits raw payloads and normalized trades."""

    def __init__(
        self,
        raw_payloads: list[Mapping[str, Any]],
        symbol: str = "TEST",
    ) -> None:
        super().__init__(symbol=symbol)
        self._raw_payloads = raw_payloads
        self.commands: list[tuple[str, str | None]] = []

    async def connect(self) -> None:
        self.commands.append(("connect", None))

    async def authenticate(self) -> None:
        self.commands.append(("authenticate", None))

    async def subscribe(self, symbol: str) -> None:
        self.commands.append(("subscribe", symbol))

    async def disconnect(self) -> None:
        self.commands.append(("disconnect", None))

    async def _run_ingestion_loop(self) -> AsyncIterator[Mapping[str, Any]]:
        for payload in self._raw_payloads:
            await asyncio.sleep(0)
            yield payload

    async def raw_messages(self) -> AsyncIterator[Mapping[str, Any]]:
        async for payload in self._run_ingestion_loop():
            yield payload

    async def stream_raw_payloads(self) -> AsyncIterator[Mapping[str, Any]]:
        async for payload in self._run_ingestion_loop():
            yield payload

    def extract_trade_ticks(self, raw_message: Any) -> list[dict[str, Any]]:
        if not isinstance(raw_message, Mapping):
            return []

        payload_type = raw_message.get("type")
        if payload_type != "trade_batch":
            return []

        return [
            {
                "p": float(trade["price"]),
                "s": int(trade["size"]),
                "t": int(trade["timestamp_ms"]),
            }
            for trade in raw_message.get("trades", [])
        ]

    def message_event_count(self, raw_message: Any) -> int:
        if not isinstance(raw_message, Mapping):
            return 0
        if raw_message.get("type") != "trade_batch":
            return 1
        return len(raw_message.get("trades", []))


class NeverEmitBoundaryProvider:
    def __call__(self, context: dict[str, Any]) -> bool:
        return False


class DataStreamPipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_raw_payloads_are_exposed_without_normalization(self) -> None:
        raw_payloads = _build_generic_payloads(total_ticks=12, ticks_per_message=3)
        provider = MockGenericProvider(raw_payloads)

        observed_payloads = [
            payload async for payload in provider.stream_raw_payloads()
        ]

        self.assertEqual(observed_payloads, raw_payloads)

    async def test_generic_provider_ingestion_normalizes_ticks_into_queue(self) -> None:
        raw_payloads = _build_generic_payloads(total_ticks=20, ticks_per_message=5)
        provider = MockGenericProvider(raw_payloads, symbol="stream")
        tick_queue = TickDeque()

        stats = await ingest_trade_stream(provider, tick_queue)

        self.assertEqual(
            provider.commands,
            [
                ("connect", None),
                ("authenticate", None),
                ("subscribe", "STREAM"),
                ("disconnect", None),
            ],
        )
        self.assertEqual(stats.provider_messages, len(raw_payloads))
        self.assertEqual(stats.accepted_ticks, 20)
        self.assertEqual(stats.parse_errors, 0)
        self.assertEqual(len(tick_queue), 20)

        batch = await tick_queue.pop_batch(max_items=20)
        self.assertEqual(len(batch), 20)
        self.assertTrue(all(set(tick) == STANDARD_TICK_KEYS for tick in batch))
        self.assertTrue(all(isinstance(tick["p"], float) for tick in batch))
        self.assertTrue(all(isinstance(tick["s"], int) for tick in batch))
        self.assertTrue(all(isinstance(tick["t"], int) for tick in batch))

    async def test_generic_provider_fanout_preserves_all_ticks(self) -> None:
        total_ticks = 2_000
        raw_payloads = _build_generic_payloads(
            total_ticks=total_ticks,
            ticks_per_message=10,
        )
        provider = MockGenericProvider(raw_payloads)

        await self._assert_provider_backpressure_and_fanout(
            provider,
            total_ticks=total_ticks,
        )

    async def _assert_provider_backpressure_and_fanout(
        self,
        provider: BaseTradeStreamer,
        total_ticks: int,
    ) -> None:
        tick_queue = TickDeque()
        processor_started = asyncio.Event()
        release_processors = asyncio.Event()
        received_by_processor: dict[str, list[int]] = {
            "cumulative": [],
            "delta": [],
            "entropy": [],
        }

        def make_processor(name: str, imported_processor):
            boundary_provider = NeverEmitBoundaryProvider()

            async def processor(batch):
                await imported_processor(batch, boundary_provider)
                for tick in batch:
                    self.assertEqual(set(tick), STANDARD_TICK_KEYS)
                    self.assertIsInstance(tick["p"], float)
                    self.assertIsInstance(tick["s"], int)
                    self.assertIsInstance(tick["t"], int)
                received_by_processor[name].extend(tick["t"] for tick in batch)
                processor_started.set()
                await release_processors.wait()

            return processor

        processors = [
            make_processor("cumulative", cumulative_bucketing_processor),
            make_processor("delta", delta_threshold_processor),
            make_processor("entropy", information_entropy_processor),
        ]

        consumer_task = asyncio.create_task(
            process_queue_stub(
                tick_queue,
                processors=processors,
                max_batch_size=64,
            )
        )
        ingestion_task = asyncio.create_task(
            ingest_trade_stream(provider, tick_queue)
        )

        await asyncio.wait_for(processor_started.wait(), timeout=1.0)
        await asyncio.wait_for(ingestion_task, timeout=1.0)

        self.assertEqual(tick_queue.stats.accepted_ticks, total_ticks)
        self.assertEqual(tick_queue.stats.dropped_ticks, 0)
        self.assertGreater(len(tick_queue), 0)

        release_processors.set()
        tick_queue.close()
        processed_count = await asyncio.wait_for(consumer_task, timeout=2.0)

        self.assertEqual(processed_count, total_ticks)
        expected_timestamps = [
            1_800_000_000_000 + tick_id for tick_id in range(total_ticks)
        ]
        for received_timestamps in received_by_processor.values():
            self.assertEqual(sorted(received_timestamps), expected_timestamps)


def _build_generic_payloads(
    total_ticks: int,
    ticks_per_message: int,
) -> list[Mapping[str, Any]]:
    payloads: list[Mapping[str, Any]] = []
    tick_id = 0

    while tick_id < total_ticks:
        trades = []
        for _ in range(ticks_per_message):
            if tick_id >= total_ticks:
                break
            trades.append(
                {
                    "price": 350.0 + tick_id * 0.0001,
                    "size": 100 + (tick_id % 5),
                    "timestamp_ms": 1_800_000_000_000 + tick_id,
                    "sequence": tick_id,
                }
            )
            tick_id += 1

        payloads.append(
            {
                "type": "trade_batch",
                "source": "generic_test_stream",
                "trades": trades,
            }
        )

    return payloads


if __name__ == "__main__":
    unittest.main()
