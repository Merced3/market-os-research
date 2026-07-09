from __future__ import annotations

from pathlib import Path
import sys
import unittest


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_processors import DynamicVolumeProcessor  # noqa: E402
from data_transformers import RollingStatisticalTransformer  # noqa: E402
from engine_research.matrix_builder import MatrixBuilder  # noqa: E402


class InformationSpacePipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_streaming_processor_transformer_matrix_path(self) -> None:
        binary_rows: list[dict] = []
        matrix_builder = MatrixBuilder(sink=binary_rows)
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

        self.assertEqual(len(binary_rows), 3)
        self.assertEqual(binary_rows[0]["bar_id"], 0)
        self.assertEqual(binary_rows[0]["source_processor"], "dynamic_volume")
        self.assertEqual(binary_rows[0]["Z_price_v2_baseline"], 1)
        self.assertEqual(binary_rows[0]["Z_delta_v2_baseline"], 1)
        self.assertEqual(binary_rows[0]["Z_ticks_v2_baseline"], 1)
        self.assertEqual(binary_rows[0]["Z_price_v2_gt_1"], 0)


if __name__ == "__main__":
    unittest.main()
