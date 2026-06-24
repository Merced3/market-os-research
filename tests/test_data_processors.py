from __future__ import annotations

from pathlib import Path
import sys
import unittest


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_processors import (  # noqa: E402
    CUMULATIVE_VOLUME_SOURCE,
    DELTA_THRESHOLD_SOURCE,
    ENTROPY_SOURCE,
    CumulativeBucketingProcessor,
    DeltaThresholdProcessor,
    InformationEntropyProcessor,
)


class NumericBoundaryProvider:
    def __init__(self, threshold: float, metric: str) -> None:
        self.threshold = threshold
        self.metric = metric


class BooleanBoundaryProvider:
    def __init__(self, metric: str, threshold: float) -> None:
        self.metric = metric
        self.threshold = threshold

    def should_emit(self, context: dict) -> bool:
        return float(context[self.metric]) >= self.threshold


class DataProcessorTests(unittest.IsolatedAsyncioTestCase):
    async def test_cumulative_volume_bar_state_persists_across_batches(self) -> None:
        processor = CumulativeBucketingProcessor(
            NumericBoundaryProvider(threshold=25.0, metric="volume")
        )

        first_batch_bars = await processor(
            [
                {"p": 100.0, "s": 10, "t": 1},
                {"p": 101.0, "s": 10, "t": 2},
            ]
        )
        second_batch_bars = await processor(
            [
                {"p": 102.0, "s": 10, "t": 3},
            ]
        )

        self.assertEqual(first_batch_bars, [])
        self.assertEqual(
            second_batch_bars,
            [
                {
                    "bar_id": 0,
                    "open": 100.0,
                    "high": 102.0,
                    "low": 100.0,
                    "close": 102.0,
                    "volume": 30.0,
                    "cumulative_delta": 20.0,
                    "source_processor": CUMULATIVE_VOLUME_SOURCE,
                }
            ],
        )

    async def test_cumulative_dollar_bar_uses_injected_metric(self) -> None:
        processor = CumulativeBucketingProcessor(
            NumericBoundaryProvider(threshold=100.0, metric="dollar_value")
        )

        await processor([{"p": 10.0, "s": 5, "t": 1}])
        bars = await processor([{"p": 11.0, "s": 5, "t": 2}])

        self.assertEqual(len(bars), 1)
        self.assertEqual(bars[0]["bar_id"], 0)
        self.assertEqual(bars[0]["open"], 10.0)
        self.assertEqual(bars[0]["close"], 11.0)
        self.assertEqual(bars[0]["volume"], 10.0)
        self.assertEqual(bars[0]["source_processor"], CUMULATIVE_VOLUME_SOURCE)

    async def test_delta_threshold_inherits_equal_tick_direction(self) -> None:
        processor = DeltaThresholdProcessor(
            NumericBoundaryProvider(threshold=9.0, metric="abs_cumulative_delta")
        )

        first_batch_bars = await processor(
            [
                {"p": 100.0, "s": 10, "t": 1},
                {"p": 101.0, "s": 5, "t": 2},
            ]
        )
        second_batch_bars = await processor(
            [
                {"p": 101.0, "s": 4, "t": 3},
            ]
        )

        self.assertEqual(first_batch_bars, [])
        self.assertEqual(
            second_batch_bars,
            [
                {
                    "bar_id": 0,
                    "open": 100.0,
                    "high": 101.0,
                    "low": 100.0,
                    "close": 101.0,
                    "volume": 19.0,
                    "cumulative_delta": 9.0,
                    "source_processor": DELTA_THRESHOLD_SOURCE,
                }
            ],
        )

    async def test_entropy_processor_uses_injected_entropy_gate(self) -> None:
        processor = InformationEntropyProcessor(
            BooleanBoundaryProvider(metric="size_entropy", threshold=0.9)
        )

        first_batch_bars = await processor(
            [
                {"p": 100.0, "s": 10, "t": 1},
                {"p": 101.0, "s": 10, "t": 2},
            ]
        )
        second_batch_bars = await processor(
            [
                {"p": 102.0, "s": 20, "t": 3},
            ]
        )

        self.assertEqual(first_batch_bars, [])
        self.assertEqual(len(second_batch_bars), 1)
        self.assertEqual(second_batch_bars[0]["bar_id"], 0)
        self.assertEqual(second_batch_bars[0]["open"], 100.0)
        self.assertEqual(second_batch_bars[0]["high"], 102.0)
        self.assertEqual(second_batch_bars[0]["low"], 100.0)
        self.assertEqual(second_batch_bars[0]["close"], 102.0)
        self.assertEqual(second_batch_bars[0]["volume"], 40.0)
        self.assertEqual(second_batch_bars[0]["cumulative_delta"], 30.0)
        self.assertEqual(second_batch_bars[0]["source_processor"], ENTROPY_SOURCE)


if __name__ == "__main__":
    unittest.main()
