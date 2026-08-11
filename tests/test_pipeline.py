from __future__ import annotations

import os
from pathlib import Path
import sys
import unittest


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_processors import DynamicVolumeProcessor  # noqa: E402
from data_transformers import RollingStatisticalTransformer  # noqa: E402
from core_shared.pipeline_factory import build_information_pipeline  # noqa: E402
from engine_research.matrix_builder import MatrixBuilder  # noqa: E402
from engine_research.pattern_miner import FixedHorizonCalculator  # noqa: E402
from engine_research.walk_forward_validator import (  # noqa: E402
    evaluate_forward_performance,
    split_walk_forward,
    train_alpha_manifest,
)


class InformationSpacePipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_risk_p0_005_standard_factory_exhibits_threshold_collapse(
        self,
    ) -> None:
        """Pin RISK-P0-005 to the standard production pipeline wiring."""

        pipeline = build_information_pipeline()
        processor = pipeline.tick_processor
        self.assertIsInstance(processor, DynamicVolumeProcessor)
        self.assertEqual(processor.lookback_window, 1)
        self.assertEqual(processor.initial_volume_floor, 10.0)
        self.assertEqual(processor.active_completion_threshold, 10.0)

        await pipeline.process_tick({"p": 100.0, "s": 4, "t": 1})
        self.assertEqual(
            pipeline.evaluation_heartbeat.snapshot_bars(),
            [],
        )
        await pipeline.process_tick({"p": 100.0, "s": 6, "t": 2})
        threshold_before_second_completion = (
            processor.active_completion_threshold
        )
        await pipeline.process_tick({"p": 100.1, "s": 100, "t": 3})

        self.assertAlmostEqual(threshold_before_second_completion, 0.005)
        completed_bars = pipeline.evaluation_heartbeat.snapshot_bars()
        self.assertEqual(
            [
                (bar["volume"], bar["tick_count"])
                for bar in completed_bars
            ],
            [(10.0, 2), (100.0, 1)],
        )

    async def test_streaming_processor_transformer_matrix_path(self) -> None:
        matrix_builder = MatrixBuilder(max_rows=10)
        transformer = RollingStatisticalTransformer(
            sink=matrix_builder.process_packet,
            lookback_scales=[2],
        )
        processor = DynamicVolumeProcessor(
            sink=transformer.process_bar,
            lookback_window=1,
            initial_volume_floor=10.0,
        )

        await processor.process_tick({"p": 100.0, "s": 10, "t": 1})
        await processor.process_tick({"p": 101.0, "s": 10, "t": 2})
        await processor.process_tick({"p": 103.0, "s": 10, "t": 3})

        self.assertEqual(len(matrix_builder), 3)
        first_row = matrix_builder[0]
        self.assertEqual(first_row["bar_id"], 0)
        self.assertEqual(first_row["source_processor"], "dynamic_volume")
        self.assertEqual(first_row["Z_price_v2_baseline"], 1)
        self.assertEqual(first_row["Z_delta_v2_baseline"], 1)
        self.assertEqual(first_row["Z_ticks_v2_baseline"], 1)
        self.assertEqual(first_row["Z_price_v2_gt_1"], 0)

    async def test_full_system_end_to_end(self) -> None:
        bars: list[dict] = []
        matrix_builder = MatrixBuilder(max_rows=50)
        transformer = RollingStatisticalTransformer(
            sink=matrix_builder.process_packet,
            lookback_scales=[2],
        )

        async def bar_sink(bar: dict) -> None:
            bars.append(bar)
            await transformer.process_bar(bar)

        processor = DynamicVolumeProcessor(
            sink=bar_sink,
            lookback_window=1,
            initial_volume_floor=10.0,
        )

        for tick_id in range(50):
            await processor.process_tick(
                {
                    "p": 100.0 + tick_id,
                    "s": 10,
                    "t": 1_900_000_000_000 + tick_id,
                }
            )

        self.assertEqual(len(bars), 50)
        self.assertEqual(len(matrix_builder), 50)

        split = split_walk_forward(bars, matrix_builder, train_ratio=0.70)
        outcome_calculator = FixedHorizonCalculator(forward_window=1)
        alpha_manifest = train_alpha_manifest(
            train_bars=split.train_bars,
            train_matrix_rows=split.train_matrix_rows,
            min_support=12,
            outcome_calculator=outcome_calculator,
        )
        final_manifest = evaluate_forward_performance(
            test_bars=split.test_bars,
            test_matrix_rows=split.test_matrix_rows,
            alpha_manifest=alpha_manifest,
            outcome_calculator=outcome_calculator,
        )

        self.assertFalse(alpha_manifest.empty)
        self.assertFalse(final_manifest.empty)
        self.assertTrue((final_manifest["variance_gate"] == True).all())
        self.assertTrue((final_manifest["oos_standard_error"] == 0.0).all())
        self.assertTrue((final_manifest["oos_net_edge"] > 0.0).all())


if __name__ == "__main__":
    unittest.main()
