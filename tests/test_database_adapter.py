from __future__ import annotations

import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

import pandas as pd


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core_shared.database_adapter import (  # noqa: E402
    AlphaManifestRepository,
    SQLiteManifestAdapter,
)


class SQLiteManifestAdapterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.adapter = SQLiteManifestAdapter(":memory:")
        self.repository: AlphaManifestRepository = self.adapter

    def tearDown(self) -> None:
        self.adapter.close()

    def test_initialization_creates_manifest_schema(self) -> None:
        columns = {
            row["name"]: row
            for row in self.adapter._connection.execute(
                "PRAGMA table_info(active_manifests)"
            ).fetchall()
        }

        self.assertEqual(
            set(columns),
            {
                "asset",
                "serial_number",
                "depth",
                "oos_win_rate",
                "oos_net_edge",
                "oos_standard_error",
                "discovered_at",
                "is_active",
            },
        )
        self.assertEqual(columns["is_active"]["dflt_value"], "1")

        unique_indexes = [
            row
            for row in self.adapter._connection.execute(
                "PRAGMA index_list(active_manifests)"
            ).fetchall()
            if row["unique"] == 1
        ]
        indexed_columns = {
            tuple(
                column["name"]
                for column in self.adapter._connection.execute(
                    f"PRAGMA index_info('{index_row['name']}')"
                ).fetchall()
            )
            for index_row in unique_indexes
        }
        self.assertIn(("asset", "serial_number"), indexed_columns)

    def test_initialization_creates_missing_parent_directories(self) -> None:
        with TemporaryDirectory() as temporary_directory:
            database_path = (
                Path(temporary_directory)
                / "nested"
                / "manifests"
                / "live_alpha.db"
            )
            self.assertFalse(database_path.parent.exists())

            adapter = SQLiteManifestAdapter(str(database_path))
            try:
                self.assertTrue(database_path.parent.is_dir())
                self.assertTrue(database_path.is_file())
                adapter.upsert_manifest("QQQ", _manifest().iloc[[0]])
                self.assertEqual(
                    len(adapter.get_active_patterns("QQQ")),
                    1,
                )
            finally:
                adapter.close()

    def test_upsert_inserts_and_queries_active_patterns_through_interface(
        self,
    ) -> None:
        self.repository.upsert_manifest("QQQ", _manifest())

        patterns = self.repository.get_active_patterns("QQQ")

        self.assertEqual(len(patterns), 2)
        self.assertEqual(patterns[0]["serial_number"], "SR_price__delta")
        self.assertEqual(patterns[0]["depth"], 2)
        self.assertEqual(patterns[0]["oos_win_rate"], 0.75)
        self.assertEqual(patterns[0]["oos_net_edge"], 1.5)
        self.assertEqual(patterns[0]["oos_standard_error"], 0.1)
        self.assertTrue(patterns[0]["is_active"])
        self.assertTrue(patterns[0]["discovered_at"])

    def test_upsert_updates_and_reactivates_existing_pattern(self) -> None:
        original = _manifest().iloc[[0]].copy()
        self.repository.upsert_manifest("QQQ", original)
        discovered_at = self.repository.get_active_patterns("QQQ")[0][
            "discovered_at"
        ]
        with self.adapter._connection:
            self.adapter._connection.execute(
                """
                UPDATE active_manifests
                SET is_active = 0
                WHERE asset = ? AND serial_number = ?
                """,
                ("QQQ", "SR_price__delta"),
            )

        updated = original.assign(
            depth=3,
            oos_win_rate=0.9,
            oos_net_edge=2.25,
            oos_standard_error=0.05,
        )
        self.repository.upsert_manifest("QQQ", updated)

        patterns = self.repository.get_active_patterns("QQQ")
        self.assertEqual(len(patterns), 1)
        self.assertEqual(patterns[0]["depth"], 3)
        self.assertEqual(patterns[0]["oos_win_rate"], 0.9)
        self.assertEqual(patterns[0]["oos_net_edge"], 2.25)
        self.assertEqual(patterns[0]["oos_standard_error"], 0.05)
        self.assertTrue(patterns[0]["is_active"])
        self.assertEqual(patterns[0]["discovered_at"], discovered_at)

    def test_query_isolated_by_asset_and_active_state(self) -> None:
        self.repository.upsert_manifest("QQQ", _manifest().iloc[[0]])
        self.repository.upsert_manifest("SPY", _manifest().iloc[[1]])
        with self.adapter._connection:
            self.adapter._connection.execute(
                """
                UPDATE active_manifests
                SET is_active = 0
                WHERE asset = ?
                """,
                ("QQQ",),
            )

        self.assertEqual(self.repository.get_active_patterns("QQQ"), [])
        spy_patterns = self.repository.get_active_patterns("SPY")
        self.assertEqual(len(spy_patterns), 1)
        self.assertEqual(spy_patterns[0]["asset"], "SPY")


def _manifest() -> pd.DataFrame:
    return pd.DataFrame.from_records(
        [
            {
                "serial_number": "SR_price__delta",
                "depth": 2,
                "oos_win_rate": 0.75,
                "oos_net_edge": 1.5,
                "oos_standard_error": 0.1,
            },
            {
                "serial_number": "SR_delta__ticks",
                "depth": 2,
                "oos_win_rate": 0.6,
                "oos_net_edge": 0.8,
                "oos_standard_error": 0.08,
            },
        ]
    )


if __name__ == "__main__":
    unittest.main()
