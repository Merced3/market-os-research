from __future__ import annotations

import os
from pathlib import Path
import sys
import unittest


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from engine_research.matrix_builder import (  # noqa: E402
    MatrixBuilder,
    MatrixBuilderInputError,
    expected_binary_feature_count,
)


class MatrixBuilderTests(unittest.IsolatedAsyncioTestCase):
    async def test_process_packet_maps_all_whitepaper_bucket_edges(self) -> None:
        builder = MatrixBuilder(max_rows=10)

        await builder.process_packet(
            {
                "bar_id": 7,
                "source_processor": "dynamic_volume",
                "Z_low_v20": -2.0,
                "Z_low_mid_v20": -1.0,
                "Z_base_v20": 0.0,
                "Z_active_v20": 1.0,
                "Z_burst_v20": 2.0,
                "Z_outlier_v20": 3.0,
            }
        )

        self.assertEqual(len(builder), 1)
        row = builder[0]
        self.assertEqual(row["bar_id"], 7)
        self.assertEqual(row["source_processor"], "dynamic_volume")

        self.assertEqual(row["Z_low_v20_lt_neg2"], 1)
        self.assertEqual(row["Z_low_v20_lt_neg1"], 0)
        self.assertEqual(row["Z_low_mid_v20_lt_neg1"], 1)
        self.assertEqual(row["Z_low_mid_v20_baseline"], 0)
        self.assertEqual(row["Z_base_v20_baseline"], 1)
        self.assertEqual(row["Z_active_v20_gt_1"], 1)
        self.assertEqual(row["Z_active_v20_baseline"], 0)
        self.assertEqual(row["Z_burst_v20_gt_2"], 1)
        self.assertEqual(row["Z_burst_v20_gt_1"], 0)
        self.assertEqual(row["Z_outlier_v20_gt_3"], 1)
        self.assertEqual(row["Z_outlier_v20_gt_2"], 0)

    async def test_non_finite_z_score_activates_no_bucket(self) -> None:
        builder = MatrixBuilder(max_rows=10)

        await builder.process_packet(
            {
                "bar_id": 1,
                "source_processor": "dynamic_volume",
                "Z_price_v20": float("nan"),
            }
        )

        feature_values = [
            value
            for key, value in builder[0].items()
            if key not in {"bar_id", "source_processor"}
        ]
        self.assertEqual(feature_values, [0, 0, 0, 0, 0, 0])

    async def test_async_sink_receives_single_binary_row_payload(self) -> None:
        received: list[dict] = []

        async def sink(row: dict) -> None:
            received.append(row)

        builder = MatrixBuilder(sink=sink)
        await builder.process_packet(
            {
                "bar_id": 2,
                "source_processor": "dynamic_volume",
                "Z_ticks_v50": 0.0,
            }
        )

        self.assertEqual(len(received), 1)
        self.assertEqual(received[0]["Z_ticks_v50_baseline"], 1)

    async def test_rejects_unknown_non_metadata_keys(self) -> None:
        builder = MatrixBuilder()

        with self.assertRaises(MatrixBuilderInputError):
            await builder.process_packet(
                {
                    "bar_id": 3,
                    "source_processor": "dynamic_volume",
                    "price": 100.0,
                }
            )

    async def test_retains_only_max_rows_and_supports_batch_reads(self) -> None:
        builder = MatrixBuilder(max_rows=3)

        for bar_id in range(5):
            await builder.process_packet(
                {
                    "bar_id": bar_id,
                    "source_processor": "dynamic_volume",
                    "Z_price_v20": 0.0,
                }
            )

        self.assertEqual(len(builder), 3)
        self.assertEqual([row["bar_id"] for row in builder], [2, 3, 4])
        self.assertEqual(
            [row["bar_id"] for row in builder[1:]],
            [3, 4],
        )
        self.assertEqual(
            [row["bar_id"] for row in builder.snapshot()],
            [2, 3, 4],
        )

    async def test_snapshot_is_a_deeply_isolated_copy(self) -> None:
        builder = MatrixBuilder(max_rows=3)
        source_metadata = {
            "name": "dynamic_volume",
            "labels": ["rehydrated"],
        }
        await builder.process_packet(
            {
                "bar_id": 1,
                "source_processor": source_metadata,
                "Z_price_v20": 0.0,
            }
        )

        snapshot = builder.snapshot()
        snapshot[0]["source_processor"]["labels"].append("mutated")
        snapshot[0]["Z_price_v20_baseline"] = 0

        retained_row = builder.snapshot()[0]
        self.assertEqual(
            retained_row["source_processor"]["labels"],
            ["rehydrated"],
        )
        self.assertEqual(retained_row["Z_price_v20_baseline"], 1)

    def test_rejects_invalid_max_rows(self) -> None:
        for invalid_max_rows in (0, -1, True, 1.5):
            with self.subTest(max_rows=invalid_max_rows):
                with self.assertRaises(MatrixBuilderInputError):
                    MatrixBuilder(max_rows=invalid_max_rows)

    def test_expected_binary_feature_count_uses_six_bucket_schema(self) -> None:
        self.assertEqual(expected_binary_feature_count(3), 18)


if __name__ == "__main__":
    unittest.main()
