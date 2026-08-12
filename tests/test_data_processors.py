"""Focused processor tests.

Run with: ``python -m pytest tests/test_data_processors.py -v``
"""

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
from data_processors import (  # noqa: E402
    BarDeliveryError,
    DynamicVolumeProcessor,
    RollingWelford,
)


def _processor_state_snapshot(processor: DynamicVolumeProcessor) -> dict:
    state = processor.state
    return {
        "bar_id": state.bar_id,
        "open_price": state.open_price,
        "high_price": state.high_price,
        "low_price": state.low_price,
        "close_price": state.close_price,
        "volume": state.volume,
        "dollar_value": state.dollar_value,
        "cumulative_delta": state.cumulative_delta,
        "tick_count": state.tick_count,
        "previous_price": state.previous_price,
        "previous_direction": state.previous_direction,
        "size_counts": dict(state.size_counts),
        "direction_counts": dict(state.direction_counts),
        "rolling_count": processor.rolling_volume.count,
        "rolling_mean": processor.rolling_volume.mean,
        "rolling_variance": processor.rolling_volume.variance,
        "completion_threshold": processor.active_completion_threshold,
    }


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
        self.assertEqual(processor.state.bar_id, 1)
        self.assertEqual(processor.state.tick_count, 0)
        self.assertEqual(processor.rolling_volume.count, 1)
        self.assertEqual(processor.rolling_volume.mean, 10.0)
        self.assertEqual(processor.dropped_ticks_count, 0)

    async def test_risk_p1_005_non_finite_sizes_do_not_mutate_state(
        self,
    ) -> None:
        invalid_sizes = (
            ("nan", float("nan")),
            ("positive_infinity", float("inf")),
            ("negative_infinity", float("-inf")),
        )

        for label, invalid_size in invalid_sizes:
            with self.subTest(size=label):
                bars: list[dict] = []
                with patch.object(
                    data_processors,
                    "monotonic",
                    side_effect=(10.0, 20.0, 30.0),
                ):
                    processor = DynamicVolumeProcessor(
                        sink=bars,
                        lookback_window=1,
                        initial_volume_floor=10.0,
                    )
                    await processor.process_tick(
                        {"p": 100.0, "s": 4, "t": 1}
                    )
                    state_before_invalid = _processor_state_snapshot(
                        processor
                    )
                    pulse_before_invalid = processor.last_processed_time

                    await processor.process_tick(
                        {"p": 999.0, "s": invalid_size, "t": 2}
                    )

                    self.assertEqual(bars, [])
                    self.assertEqual(processor.dropped_ticks_count, 1)
                    self.assertEqual(
                        _processor_state_snapshot(processor),
                        state_before_invalid,
                    )
                    self.assertEqual(
                        processor.last_processed_time,
                        pulse_before_invalid,
                    )

                    await processor.process_tick(
                        {"p": 101.0, "s": 6, "t": 3}
                    )

                self.assertEqual(
                    bars,
                    [
                        {
                            "bar_id": 0,
                            "open": 100.0,
                            "high": 101.0,
                            "low": 100.0,
                            "close": 101.0,
                            "volume": 10.0,
                            "cumulative_delta": 6.0,
                            "tick_count": 2,
                            "source_processor": "dynamic_volume",
                        }
                    ],
                )
                self.assertEqual(processor.state.bar_id, 1)
                self.assertEqual(processor.state.previous_price, 101.0)
                self.assertEqual(processor.state.previous_direction, 1)
                self.assertEqual(processor.rolling_volume.count, 1)
                self.assertEqual(processor.rolling_volume.mean, 10.0)
                self.assertEqual(processor.dropped_ticks_count, 1)
                self.assertEqual(processor.last_processed_time, 30.0)

    async def test_risk_p1_005_zero_size_behavior_is_unchanged(self) -> None:
        bars: list[dict] = []
        processor = DynamicVolumeProcessor(
            sink=bars,
            lookback_window=1,
            initial_volume_floor=10.0,
        )

        await processor.process_tick({"p": 100.0, "s": 0, "t": 1})

        self.assertEqual(bars, [])
        self.assertEqual(processor.state.volume, 0.0)
        self.assertEqual(processor.state.tick_count, 1)
        self.assertEqual(processor.state.size_counts, {0.0: 1})
        self.assertEqual(processor.dropped_ticks_count, 0)

        await processor.process_tick({"p": 101.0, "s": 10, "t": 2})

        self.assertEqual(len(bars), 1)
        self.assertEqual(bars[0]["bar_id"], 0)
        self.assertEqual(bars[0]["open"], 100.0)
        self.assertEqual(bars[0]["close"], 101.0)
        self.assertEqual(bars[0]["volume"], 10.0)
        self.assertEqual(bars[0]["cumulative_delta"], 10.0)
        self.assertEqual(bars[0]["tick_count"], 2)
        self.assertEqual(processor.rolling_volume.mean, 10.0)

    async def _assert_sink_failure_is_fatal_without_commit(
        self,
        sink,
        received: list[dict],
    ) -> None:
        processor = DynamicVolumeProcessor(
            sink=sink,
            lookback_window=1,
            initial_volume_floor=10.0,
        )
        initial_pulse = processor.last_processed_time
        initial_threshold = processor.active_completion_threshold

        with (
            patch.object(data_processors.logger, "warning") as invalid_warning,
            patch.object(data_processors.logger, "exception") as fatal_log,
        ):
            with self.assertRaises(BarDeliveryError) as first_failure:
                await processor.process_tick({"p": 100.0, "s": 10, "t": 1})

            self.assertIsInstance(first_failure.exception.__cause__, RuntimeError)
            state_after_failure = _processor_state_snapshot(processor)

            with self.assertRaises(BarDeliveryError) as halted_failure:
                await processor.process_tick({"p": 101.0, "s": 1, "t": 2})

        self.assertIs(
            halted_failure.exception.__cause__,
            first_failure.exception.__cause__,
        )
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0]["bar_id"], 0)
        self.assertEqual(received[0]["volume"], 10.0)
        self.assertEqual(processor.dropped_ticks_count, 0)
        self.assertEqual(invalid_warning.call_count, 0)
        self.assertEqual(fatal_log.call_count, 1)
        self.assertEqual(processor.last_processed_time, initial_pulse)
        self.assertEqual(processor.state.bar_id, 0)
        self.assertEqual(processor.state.open_price, 100.0)
        self.assertEqual(processor.state.close_price, 100.0)
        self.assertEqual(processor.state.volume, 10.0)
        self.assertEqual(processor.state.tick_count, 1)
        self.assertEqual(processor.rolling_volume.count, 0)
        self.assertEqual(processor.rolling_volume.mean, 0.0)
        self.assertEqual(
            processor.active_completion_threshold,
            initial_threshold,
        )
        self.assertEqual(
            _processor_state_snapshot(processor),
            state_after_failure,
        )

    async def test_risk_p1_006_sync_sink_failure_is_fatal_without_commit(
        self,
    ) -> None:
        received: list[dict] = []

        def failing_sink(bar: dict) -> None:
            received.append(dict(bar))
            raise RuntimeError("synchronous sink failed")

        await self._assert_sink_failure_is_fatal_without_commit(
            failing_sink,
            received,
        )

    async def test_risk_p1_006_async_sink_failure_is_fatal_without_commit(
        self,
    ) -> None:
        received: list[dict] = []

        async def failing_sink(bar: dict) -> None:
            received.append(dict(bar))
            raise RuntimeError("asynchronous sink failed")

        await self._assert_sink_failure_is_fatal_without_commit(
            failing_sink,
            received,
        )

    async def test_risk_p1_006_successful_delivery_commits_once(self) -> None:
        received: list[dict] = []

        def sink(bar: dict) -> None:
            received.append(dict(bar))

        processor = DynamicVolumeProcessor(
            sink=sink,
            lookback_window=2,
            initial_volume_floor=10.0,
        )

        await processor.process_tick({"p": 100.0, "s": 10, "t": 1})
        await processor.process_tick({"p": 101.0, "s": 20, "t": 2})

        self.assertEqual(
            [(bar["bar_id"], bar["volume"]) for bar in received],
            [(0, 10.0), (1, 20.0)],
        )
        self.assertEqual(processor.state.bar_id, 2)
        self.assertEqual(processor.state.tick_count, 0)
        self.assertEqual(processor.state.volume, 0.0)
        self.assertEqual(processor.rolling_volume.count, 2)
        self.assertEqual(processor.rolling_volume.mean, 15.0)
        self.assertAlmostEqual(processor.active_completion_threshold, 0.0075)
        self.assertEqual(processor.dropped_ticks_count, 0)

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
