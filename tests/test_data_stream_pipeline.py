from __future__ import annotations

import asyncio
from copy import deepcopy
import os
from pathlib import Path
import sys
from typing import Any, AsyncIterator, Mapping
import unittest
from unittest.mock import patch


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_processors import DynamicVolumeProcessor  # noqa: E402
from data_stream import (  # noqa: E402
    BaseTradeStreamer,
    DataStreamError,
    PROVIDER_EVIDENCE_KEY,
    STANDARD_TICK_KEYS,
    TickDeque,
    TickQueueClosedError,
    ingest_trade_stream,
    normalize_trade_tick,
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


class DataStreamPipelineTests(unittest.IsolatedAsyncioTestCase):
    def test_plain_compatibility_tick_retains_exact_three_key_shape(self) -> None:
        normalized = normalize_trade_tick(
            {
                "p": "501.25",
                "s": "10",
                "t": "1900000000123",
                "unscoped_extra": "not-provider-evidence",
            }
        )

        self.assertEqual(
            normalized,
            {"p": 501.25, "s": 10, "t": 1_900_000_000_123},
        )
        self.assertEqual(set(normalized), STANDARD_TICK_KEYS)

    async def test_queue_preserves_deep_copied_provider_evidence(self) -> None:
        provider_record = {
            "ev": "T",
            "p": 501.25,
            "s": 10,
            "t": 1_900_000_000_123,
            "q": 42,
            "future_provider_field": {"nested": ["kept"]},
        }
        expected_record = deepcopy(provider_record)
        source_tick = {
            "p": 501.25,
            "s": 10,
            "t": 1_900_000_000_123,
            PROVIDER_EVIDENCE_KEY: {
                "provider": "massive_polygon",
                "source": "live",
                "record": provider_record,
            },
        }

        normalized = normalize_trade_tick(source_tick)
        provider_record["future_provider_field"]["nested"].append(
            "source-mutated"
        )
        self.assertEqual(
            normalized[PROVIDER_EVIDENCE_KEY]["record"],
            expected_record,
        )

        tick_queue = TickDeque(maxsize=1)
        await tick_queue.append(normalized)
        normalized[PROVIDER_EVIDENCE_KEY]["record"]["future_provider_field"][
            "nested"
        ].append("normalized-mutated")

        queued_tick = (await tick_queue.pop_batch(max_items=1))[0]
        self.assertEqual(
            set(queued_tick),
            STANDARD_TICK_KEYS | {PROVIDER_EVIDENCE_KEY},
        )
        self.assertEqual(
            queued_tick[PROVIDER_EVIDENCE_KEY],
            {
                "provider": "massive_polygon",
                "source": "live",
                "record": expected_record,
            },
        )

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

    async def test_ingestion_updates_network_read_pulse(self) -> None:
        raw_payloads = _build_generic_payloads(total_ticks=2, ticks_per_message=1)

        with patch(
            "data_stream.monotonic",
            side_effect=(10.0, 20.0, 30.0),
        ):
            provider = MockGenericProvider(raw_payloads)
            self.assertEqual(provider.last_network_read_time, 10.0)

            await ingest_trade_stream(provider, TickDeque())

        self.assertEqual(provider.last_network_read_time, 30.0)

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
        queue_capacity = 128
        tick_queue = TickDeque(maxsize=queue_capacity)
        processor_started = asyncio.Event()
        release_processors = asyncio.Event()
        received_timestamps: list[int] = []
        emitted_bars: list[dict[str, Any]] = []
        dynamic_processor = DynamicVolumeProcessor(
            sink=emitted_bars,
            lookback_window=3,
            initial_volume_floor=float(total_ticks * 1_000),
        )

        async def processor(batch):
            for tick in batch:
                self.assertEqual(set(tick), STANDARD_TICK_KEYS)
                self.assertIsInstance(tick["p"], float)
                self.assertIsInstance(tick["s"], int)
                self.assertIsInstance(tick["t"], int)
                received_timestamps.append(tick["t"])
                await dynamic_processor.process_tick(tick)
            processor_started.set()
            await release_processors.wait()

        consumer_task = asyncio.create_task(
            process_queue_stub(
                tick_queue,
                processors=[processor],
                max_batch_size=64,
            )
        )
        ingestion_task = asyncio.create_task(
            ingest_trade_stream(provider, tick_queue)
        )

        await asyncio.wait_for(processor_started.wait(), timeout=1.0)
        await _wait_for_condition(
            lambda: len(tick_queue) == queue_capacity,
            timeout=1.0,
        )

        self.assertFalse(ingestion_task.done())
        self.assertEqual(tick_queue.stats.dropped_ticks, 0)
        self.assertGreater(tick_queue.stats.backpressure_events, 0)
        self.assertLessEqual(
            tick_queue.stats.max_queue_depth,
            queue_capacity,
        )

        release_processors.set()
        await asyncio.wait_for(ingestion_task, timeout=2.0)
        tick_queue.close()
        processed_count = await asyncio.wait_for(consumer_task, timeout=2.0)

        self.assertEqual(tick_queue.stats.accepted_ticks, total_ticks)
        self.assertEqual(processed_count, total_ticks)
        expected_timestamps = [
            1_800_000_000_000 + tick_id for tick_id in range(total_ticks)
        ]
        self.assertEqual(received_timestamps, expected_timestamps)
        self.assertEqual(emitted_bars, [])

    async def test_constructor_rejects_unbounded_or_invalid_capacity(self) -> None:
        for maxsize in (0, -1, True, 1.5, None):
            with self.subTest(maxsize=maxsize):
                with self.assertRaises(DataStreamError):
                    TickDeque(maxsize=maxsize)  # type: ignore[arg-type]

    async def test_invalid_batch_is_atomic(self) -> None:
        tick_queue = TickDeque(maxsize=2)

        with self.assertRaises(DataStreamError):
            await tick_queue.append_many(
                [
                    {"p": 100.0, "s": 1, "t": 1},
                    {"p": 101.0, "s": 1},
                ]
            )

        self.assertEqual(len(tick_queue), 0)
        self.assertEqual(tick_queue.stats.accepted_ticks, 0)

    async def test_close_wakes_empty_consumer(self) -> None:
        tick_queue = TickDeque(maxsize=1)
        consumer = asyncio.create_task(tick_queue.pop_batch())
        await asyncio.sleep(0)

        tick_queue.close()

        self.assertEqual(await asyncio.wait_for(consumer, timeout=1.0), [])

    async def test_close_wakes_full_queue_producer_without_dropping(self) -> None:
        tick_queue = TickDeque(maxsize=1)
        first_tick = {"p": 100.0, "s": 1, "t": 1}
        await tick_queue.append(first_tick)
        blocked_producer = asyncio.create_task(
            tick_queue.append({"p": 101.0, "s": 1, "t": 2})
        )
        await _wait_for_condition(
            lambda: tick_queue.stats.backpressure_events == 1,
            timeout=1.0,
        )

        tick_queue.close()

        with self.assertRaises(TickQueueClosedError):
            await asyncio.wait_for(blocked_producer, timeout=1.0)
        self.assertEqual(await tick_queue.pop_batch(), [first_tick])
        self.assertEqual(await tick_queue.pop_batch(), [])
        self.assertEqual(tick_queue.stats.dropped_ticks, 0)

    async def test_cancelled_backpressure_leaves_no_orphan_put(self) -> None:
        tick_queue = TickDeque(maxsize=1)
        first_tick = {"p": 100.0, "s": 1, "t": 1}
        await tick_queue.append(first_tick)
        blocked_producer = asyncio.create_task(
            tick_queue.append({"p": 101.0, "s": 1, "t": 2})
        )
        await _wait_for_condition(
            lambda: tick_queue.stats.backpressure_events == 1,
            timeout=1.0,
        )

        blocked_producer.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await blocked_producer

        self.assertEqual(await tick_queue.pop_batch(), [first_tick])
        await asyncio.sleep(0)
        self.assertEqual(len(tick_queue), 0)
        self.assertEqual(tick_queue.stats.accepted_ticks, 1)

    async def test_overlap_watermark_filters_queued_and_blocked_ticks(self) -> None:
        tick_queue = TickDeque(maxsize=1)
        await tick_queue.append({"p": 100.0, "s": 1, "t": 100})
        blocked_batch = asyncio.create_task(
            tick_queue.append_many(
                [
                    {"p": 101.0, "s": 1, "t": 101},
                    {"p": 103.0, "s": 1, "t": 103},
                ]
            )
        )
        await _wait_for_condition(
            lambda: tick_queue.stats.backpressure_events >= 1,
            timeout=1.0,
        )

        self.assertEqual(tick_queue.discard_through(101), 1)
        await asyncio.sleep(0)

        # The previously blocked t=101 put may complete after the watermark;
        # pop_batch applies the watermark again and never exposes it.
        first_visible_batch = await tick_queue.pop_batch(max_items=1)
        if not first_visible_batch:
            await asyncio.sleep(0)
            first_visible_batch = await tick_queue.pop_batch(max_items=1)

        await asyncio.wait_for(blocked_batch, timeout=1.0)
        self.assertEqual([tick["t"] for tick in first_visible_batch], [103])
        self.assertEqual(tick_queue.stats.overlap_ticks_discarded, 2)
        self.assertEqual(tick_queue.stats.dropped_ticks, 0)


async def _wait_for_condition(predicate, timeout: float) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not met before timeout")
        await asyncio.sleep(0)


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
