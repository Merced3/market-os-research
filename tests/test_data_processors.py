from __future__ import annotations

import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import data_processors  # noqa: E402
from data_processors import DynamicVolumeProcessor, RollingWelford  # noqa: E402


class DataProcessorTests(unittest.IsolatedAsyncioTestCase):
    async def test_risk_p0_005_production_threshold_collapse_is_observable(
        self,
    ) -> None:
        """Characterize RISK-P0-005 without choosing a replacement bar rule."""

        bars: list[dict] = []
        processor = DynamicVolumeProcessor(
            sink=bars,
            lookback_window=1,
            initial_volume_floor=10.0,
        )
        with self.assertRaises(AttributeError):
            setattr(processor, "active_completion_threshold", 20.0)

        threshold_before_first_completion = (
            processor.active_completion_threshold
        )
        await processor.process_tick({"p": 100.0, "s": 4, "t": 1})

        self.assertEqual(bars, [])
        self.assertEqual(processor.active_completion_threshold, 10.0)

        await processor.process_tick({"p": 100.0, "s": 6, "t": 2})

        self.assertEqual(threshold_before_first_completion, 10.0)
        self.assertEqual(bars[0]["volume"], 10.0)
        self.assertEqual(bars[0]["tick_count"], 2)

        threshold_before_second_completion = (
            processor.active_completion_threshold
        )
        await processor.process_tick({"p": 100.1, "s": 100, "t": 3})

        self.assertAlmostEqual(threshold_before_second_completion, 0.005)
        self.assertEqual(bars[1]["volume"], 100.0)
        self.assertEqual(bars[1]["tick_count"], 1)

        threshold_before_third_completion = (
            processor.active_completion_threshold
        )
        await processor.process_tick({"p": 100.2, "s": 25, "t": 4})

        self.assertAlmostEqual(threshold_before_third_completion, 0.05)
        self.assertEqual(bars[2]["volume"], 25.0)
        self.assertEqual(bars[2]["tick_count"], 1)

    async def test_dynamic_volume_bootstrap_uses_initial_floor(self) -> None:
        bars: list[dict] = []
        processor = DynamicVolumeProcessor(
            sink=bars,
            lookback_window=2,
            initial_volume_floor=25.0,
        )
        self.assertFalse(processor.is_ready)

        await processor.process_tick({"p": 100.0, "s": 10, "t": 1})
        await processor.process_tick({"p": 101.0, "s": 10, "t": 2})
        self.assertEqual(bars, [])

        await processor.process_tick({"p": 102.0, "s": 5, "t": 3})

        self.assertEqual(
            bars,
            [
                {
                    "bar_id": 0,
                    "open": 100.0,
                    "high": 102.0,
                    "low": 100.0,
                    "close": 102.0,
                    "volume": 25.0,
                    "cumulative_delta": 15.0,
                    "tick_count": 3,
                    "source_processor": "dynamic_volume",
                }
            ],
        )
        self.assertEqual(processor.rolling_volume.count, 1)
        self.assertEqual(processor.rolling_volume.mean, 25.0)
        self.assertFalse(processor.is_ready)

    async def test_dynamic_volume_switches_to_rolling_threshold_after_bootstrap(
        self,
    ) -> None:
        bars: list[dict] = []
        processor = DynamicVolumeProcessor(
            sink=bars,
            lookback_window=2,
            initial_volume_floor=10.0,
        )

        await processor.process_tick({"p": 100.0, "s": 10, "t": 1})
        await processor.process_tick({"p": 101.0, "s": 20, "t": 2})
        self.assertEqual(len(bars), 2)
        self.assertEqual(processor.rolling_volume.count, 2)
        self.assertEqual(processor.rolling_volume.mean, 15.0)
        self.assertTrue(processor.is_ready)

        await processor.process_tick({"p": 102.0, "s": 1, "t": 3})

        self.assertEqual(len(bars), 3)
        self.assertEqual(bars[-1]["bar_id"], 2)
        self.assertEqual(bars[-1]["volume"], 1.0)
        self.assertEqual(bars[-1]["source_processor"], "dynamic_volume")

    async def test_dynamic_volume_accepts_async_sink_with_single_bar_payload(
        self,
    ) -> None:
        received: list[dict] = []

        async def sink(bar: dict) -> None:
            received.append(bar)

        processor = DynamicVolumeProcessor(
            sink=sink,
            lookback_window=1,
            initial_volume_floor=10.0,
        )

        await processor.process_tick({"p": 350.0, "s": 10, "t": 1})

        self.assertEqual(len(received), 1)
        self.assertIsInstance(received[0], dict)
        self.assertEqual(received[0]["volume"], 10.0)

    async def test_dynamic_volume_drops_and_logs_corrupted_ticks(self) -> None:
        bars: list[dict] = []
        processor = DynamicVolumeProcessor(
            sink=bars,
            lookback_window=1,
            initial_volume_floor=10.0,
        )
        corrupted_ticks = (
            {"p": 100.0, "s": -5, "t": 1},
            {"p": float("nan"), "s": 10, "t": 2},
        )
        initial_processed_time = processor.last_processed_time

        with patch.object(data_processors.logger, "warning") as warning:
            for tick in corrupted_ticks:
                await processor.process_tick(tick)

        self.assertEqual(processor.dropped_ticks_count, 2)
        self.assertEqual(warning.call_count, 2)
        self.assertEqual(bars, [])
        self.assertEqual(processor.state.tick_count, 0)
        self.assertEqual(processor.last_processed_time, initial_processed_time)

        for call, tick in zip(warning.call_args_list, corrupted_ticks):
            message = call.args[0]
            self.assertIn("Dropped invalid tick", message)
            self.assertIn(repr(tick), message)

    async def test_dynamic_volume_updates_pulse_after_successful_tick(self) -> None:
        with patch.object(
            data_processors,
            "monotonic",
            side_effect=(10.0, 20.0),
        ):
            processor = DynamicVolumeProcessor(
                sink=[],
                lookback_window=1,
                initial_volume_floor=10.0,
            )
            self.assertEqual(processor.last_processed_time, 10.0)

            await processor.process_tick({"p": 100.0, "s": 1, "t": 1})

        self.assertEqual(processor.last_processed_time, 20.0)

    def test_rolling_welford_keeps_only_active_window(self) -> None:
        rolling = RollingWelford(3)
        self.assertFalse(rolling.is_ready)

        for value in range(1, 10_001):
            rolling.update(float(value))

        self.assertEqual(rolling.count, 3)
        self.assertTrue(rolling.is_ready)
        self.assertAlmostEqual(rolling.mean, 9_999.0)
        self.assertAlmostEqual(rolling.variance, 2.0 / 3.0)
        self.assertAlmostEqual(rolling.std_dev, (2.0 / 3.0) ** 0.5)


if __name__ == "__main__":
    unittest.main()
