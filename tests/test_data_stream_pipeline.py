from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sys
from typing import Any, AsyncIterator
import unittest

# **Purpose:** The purpose of this test file is to test the data streaming pipeline.
# Example: 
#  making sure data goes from the socket
#                  |
#                  V
#           gets normalized
#                  |
#                  V
#         goes into the queue
#                  |
#                  V
#   passes safely into the processors


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_processors import (  # noqa: E402
    cumulative_bucketing_processor,
    delta_threshold_processor,
    information_entropy_processor,
)
from data_providers import (  # noqa: E402
    DEFAULT_DATA_PROVIDER,
    DEFAULT_TARGET_SYMBOL,
    POLYGON_API_KEY_ENV_VAR,
    POLYGON_STOCKS_WS_URL,
    POLYGON_WS_URL_ENV_VAR,
    TARGET_SYMBOL_ENV_VAR,
    authenticate_and_subscribe_polygon,
    create_trade_streamer_from_env,
    extract_polygon_trade_ticks,
    polygon_trade_channel,
)
from data_stream import (  # noqa: E402
    BaseTradeStreamer,
    DataStreamError,
    STANDARD_TICK_KEYS,
    TickDeque,
    ingest_trade_stream,
    process_queue_stub,
)


class MockWebSocket:
    def __init__(self, messages: list[str]) -> None:
        self._messages = messages
        self._index = 0
        self.sent_commands: list[dict[str, str]] = []

    def __aiter__(self) -> "MockWebSocket":
        return self

    async def __anext__(self) -> str:
        if self._index >= len(self._messages):
            raise StopAsyncIteration

        message = self._messages[self._index]
        self._index += 1
        await asyncio.sleep(0)
        return message

    async def send(self, payload: str) -> None:
        self.sent_commands.append(json.loads(payload))


class MockPolygonProvider(BaseTradeStreamer):
    def __init__(self, messages: list[str], symbol: str = "SPY") -> None:
        super().__init__(symbol=symbol)
        self._messages = messages
        self.commands: list[dict[str, str]] = []

    async def connect(self) -> None:
        self.commands.append({"action": "connect"})

    async def authenticate(self) -> None:
        self.commands.append({"action": "auth", "params": "mock-token"})

    async def subscribe(self, symbol: str) -> None:
        self.commands.append(
            {"action": "subscribe", "params": polygon_trade_channel(symbol)}
        )

    async def disconnect(self) -> None:
        self.commands.append({"action": "disconnect"})

    async def raw_messages(self) -> AsyncIterator[str]:
        for message in self._messages:
            await asyncio.sleep(0)
            yield message

    def extract_trade_ticks(self, raw_message: Any) -> list[dict[str, Any]]:
        return extract_polygon_trade_ticks(raw_message)

    def message_event_count(self, raw_message: Any) -> int:
        payload = json.loads(raw_message)
        return len(payload) if isinstance(payload, list) else 1


class MockAlternativeProvider(BaseTradeStreamer):
    """Secondary vendor mock with distinct command and payload protocols."""

    def __init__(self, messages: list[dict[str, Any]], symbol: str = "SPY") -> None:
        super().__init__(symbol=symbol)
        self._messages = messages
        self.commands: list[dict[str, str]] = []

    async def connect(self) -> None:
        self.commands.append({"op": "open_stream"})

    async def authenticate(self) -> None:
        self.commands.append({"op": "login", "token": "mock-alt-token"})

    async def subscribe(self, symbol: str) -> None:
        self.commands.append({"op": "listen", "topic": f"trades/{symbol}"})

    async def disconnect(self) -> None:
        self.commands.append({"op": "close_stream"})

    async def raw_messages(self) -> AsyncIterator[dict[str, Any]]:
        for message in self._messages:
            await asyncio.sleep(0)
            yield message

    def extract_trade_ticks(self, raw_message: Any) -> list[dict[str, Any]]:
        if raw_message.get("kind") != "trade_bundle":
            return []

        return [
            {
                "p": float(trade["prc"]),
                "s": int(trade["vol"]),
                "t": int(trade["epoch_ns"] // 1_000_000),
            }
            for trade in raw_message["payload"]
        ]

    def message_event_count(self, raw_message: Any) -> int:
        if not isinstance(raw_message, dict):
            return 0
        return len(raw_message.get("payload", []))


class DataStreamPipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_provider_authentication_and_subscription_commands(self) -> None:
        websocket = MockWebSocket([])

        await authenticate_and_subscribe_polygon(
            websocket,
            "test-api-key",
            symbol="spy",
        )

        self.assertEqual(
            websocket.sent_commands,
            [
                {"action": "auth", "params": "test-api-key"},
                {"action": "subscribe", "params": "T.SPY"},
            ],
        )
        self.assertEqual(polygon_trade_channel("spy"), "T.SPY")

    async def test_env_provider_factory_parameterizes_target_symbol(self) -> None:
        provider = create_trade_streamer_from_env(
            provider_name="polygon",
            environ={
                POLYGON_API_KEY_ENV_VAR: "test-api-key",
                TARGET_SYMBOL_ENV_VAR: "msft",
            },
        )

        self.assertEqual(provider.symbol, "MSFT")

    async def test_env_provider_factory_uses_template_defaults(self) -> None:
        provider = create_trade_streamer_from_env(
            environ={
                POLYGON_API_KEY_ENV_VAR: "test-api-key",
            },
        )

        self.assertEqual(DEFAULT_DATA_PROVIDER, "polygon")
        self.assertEqual(DEFAULT_TARGET_SYMBOL, "QQQ")
        self.assertEqual(provider.symbol, "QQQ")
        self.assertEqual(provider.websocket_url, POLYGON_STOCKS_WS_URL)

    async def test_env_provider_factory_uses_passed_environment_only(self) -> None:
        with self.assertRaisesRegex(DataStreamError, POLYGON_API_KEY_ENV_VAR):
            create_trade_streamer_from_env(
                environ={
                    TARGET_SYMBOL_ENV_VAR: "spy",
                    POLYGON_WS_URL_ENV_VAR: "wss://example.invalid/stocks",
                },
            )

    async def test_provider_adapter_strips_raw_vendor_keys(self) -> None:
        payload = json.dumps(
            [
                {"ev": "status", "message": "authenticated"},
                {
                    "ev": "T",
                    "sym": "SPY",
                    "i": 1,
                    "p": 350.0,
                    "s": 100,
                    "t": 1_800_000_000_000,
                },
                {"ev": "Q", "sym": "SPY", "bp": 349.9},
                {
                    "ev": "T",
                    "sym": "SPY",
                    "i": 2,
                    "p": 350.1,
                    "s": 200,
                    "t": 1_800_000_000_001,
                },
            ]
        )

        ticks = extract_polygon_trade_ticks(payload)

        self.assertEqual(
            ticks,
            [
                {"p": 350.0, "s": 100, "t": 1_800_000_000_000},
                {"p": 350.1, "s": 200, "t": 1_800_000_000_001},
            ],
        )
        self.assertTrue(all(set(tick) == STANDARD_TICK_KEYS for tick in ticks))

    async def test_provider_swap_preserves_queue_and_parallel_fanout(self) -> None:
        total_ticks = 2_000
        ticks_per_message = 10
        polygon_messages: list[str] = []
        alternative_messages: list[dict[str, Any]] = []
        tick_id = 0

        for _ in range(total_ticks // ticks_per_message):
            polygon_batch: list[dict[str, Any]] = []
            alternative_batch: list[dict[str, Any]] = []
            for _ in range(ticks_per_message):
                timestamp = 1_800_000_000_000 + tick_id
                price = 350.0 + tick_id * 0.0001
                polygon_batch.append(
                    {
                        "ev": "T",
                        "sym": "SPY",
                        "i": tick_id,
                        "p": price,
                        "s": 100,
                        "t": timestamp,
                    }
                )
                alternative_batch.append(
                    {
                        "trade_id": tick_id,
                        "ticker_symbol": "SPY",
                        "prc": str(price),
                        "vol": "100",
                        "epoch_ns": timestamp * 1_000_000,
                    }
                )
                tick_id += 1

            polygon_messages.append(json.dumps(polygon_batch))
            alternative_messages.append(
                {"kind": "trade_bundle", "payload": alternative_batch}
            )

        await self._assert_provider_backpressure_and_fanout(
            MockPolygonProvider(polygon_messages),
            total_ticks=total_ticks,
        )
        await self._assert_provider_backpressure_and_fanout(
            MockAlternativeProvider(alternative_messages),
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
            async def processor(batch):
                await imported_processor(batch)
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


if __name__ == "__main__":
    unittest.main()
