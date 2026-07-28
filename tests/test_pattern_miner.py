from __future__ import annotations

import os
from pathlib import Path
import sys
import unittest

import pandas as pd


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from engine_research.pattern_miner import (  # noqa: E402
    FixedHorizonCalculator,
    FrequentPatternMiner,
    PatternMinerInputError,
    TripleBarrierCalculator,
    build_serial_number,
)


class PatternMinerTests(unittest.TestCase):
    def test_fixed_horizon_calculator_uses_future_close_difference(self) -> None:
        bars_df = pd.DataFrame({"close": [100.0, 103.0, 101.0, 106.0]})
        calculator = FixedHorizonCalculator(forward_window=2)

        outcome = calculator.calculate(bars_df) # USB Port fires!

        self.assertEqual(outcome.iloc[0], 1.0)
        self.assertEqual(outcome.iloc[1], 3.0)
        self.assertTrue(pd.isna(outcome.iloc[2]))
        self.assertTrue(pd.isna(outcome.iloc[3]))

    def test_triple_barrier_calculator_labels_first_touch_and_expiration(
        self,
    ) -> None:
        bars_df = pd.DataFrame(
            {
                "close": [
                    100.0,
                    100.0,
                    101.0,
                    103.0,
                    103.5,
                    104.25,
                    104.25,
                    105.25,
                    107.25,
                    106.75,
                    106.0,
                    106.0,
                    107.0,
                    109.0,
                    109.25,
                    108.6,
                ]
            }
        )
        calculator = TripleBarrierCalculator(
            volatility_window=3,
            profit_multiplier=1.0,
            stop_multiplier=1.0,
            time_horizon=2,
        )

        outcomes = calculator.calculate(bars_df)

        self.assertTrue(outcomes.iloc[:3].isna().all())
        self.assertAlmostEqual(outcomes.iloc[3], 1.0)  # Upper barrier.
        self.assertAlmostEqual(outcomes.iloc[8], -1.0)  # Lower barrier.
        self.assertAlmostEqual(outcomes.iloc[13], -0.4)  # Horizon expiration.

    def test_mine_patterns_ranks_pairs_and_triplets_by_average_forward_return(
        self,
    ) -> None:
        miner = FrequentPatternMiner(
            min_support=1,
            outcome_calculator=FixedHorizonCalculator(forward_window=1),
        )

        leaderboard = miner.mine_patterns(
            bars=_bars(),
            matrix_rows=_matrix_rows(),
        )

        top = leaderboard.iloc[0]
        self.assertEqual(
            top["serial_number"],
            "SR_feature_A__feature_B__feature_C",
        )
        self.assertEqual(top["depth"], 3)
        self.assertEqual(top["support_count"], 1)
        self.assertEqual(top["avg_forward_return"], 4.0)

        pair = leaderboard.loc[
            leaderboard["serial_number"].eq("SR_feature_A__feature_B")
        ].iloc[0]
        self.assertEqual(pair["depth"], 2)
        self.assertEqual(pair["features"], ("feature_A", "feature_B"))
        self.assertEqual(pair["support_count"], 2)
        self.assertEqual(pair["win_count"], 2)
        self.assertEqual(pair["win_rate"], 1.0)
        self.assertEqual(pair["avg_forward_return"], 3.0)

    def test_min_support_filters_sparse_combinations(self) -> None:
        miner = FrequentPatternMiner(
            min_support=2,
            outcome_calculator=FixedHorizonCalculator(forward_window=1),
        )

        leaderboard = miner.mine_patterns(
            bars=_bars(),
            matrix_rows=_matrix_rows(),
        )

        self.assertNotIn(
            "SR_feature_A__feature_B__feature_C",
            set(leaderboard["serial_number"]),
        )
        self.assertTrue((leaderboard["support_count"] >= 2).all())

    def test_join_uses_bar_id_not_input_order(self) -> None:
        miner = FrequentPatternMiner(
            min_support=2,
            outcome_calculator=FixedHorizonCalculator(forward_window=1),
        )

        leaderboard = miner.mine_patterns(
            bars=list(reversed(_bars())),
            matrix_rows=list(reversed(_matrix_rows())),
        )

        top = leaderboard.iloc[0]
        self.assertEqual(top["serial_number"], "SR_feature_A__feature_B")
        self.assertEqual(top["avg_forward_return"], 3.0)

    def test_rejects_non_binary_matrix_features(self) -> None:
        miner = FrequentPatternMiner(
            min_support=1,
            outcome_calculator=FixedHorizonCalculator(forward_window=1),
        )
        bad_rows = _matrix_rows()
        bad_rows[0] = dict(bad_rows[0], feature_A=2)

        with self.assertRaises(PatternMinerInputError):
            miner.mine_patterns(bars=_bars(), matrix_rows=bad_rows)

    def test_build_serial_number_is_unbiased_feature_join(self) -> None:
        self.assertEqual(
            build_serial_number(("feature_A", "feature_B")),
            "SR_feature_A__feature_B",
        )


def _bars() -> list[dict]:
    return [
        {"bar_id": 0, "close": 100.0},
        {"bar_id": 1, "close": 102.0},
        {"bar_id": 2, "close": 101.0},
        {"bar_id": 3, "close": 105.0},
        {"bar_id": 4, "close": 104.0},
    ]


def _matrix_rows() -> list[dict]:
    return [
        {
            "bar_id": 0,
            "source_processor": "dynamic_volume",
            "feature_A": 1,
            "feature_B": 1,
            "feature_C": 0,
        },
        {
            "bar_id": 1,
            "source_processor": "dynamic_volume",
            "feature_A": 1,
            "feature_B": 0,
            "feature_C": 1,
        },
        {
            "bar_id": 2,
            "source_processor": "dynamic_volume",
            "feature_A": 1,
            "feature_B": 1,
            "feature_C": 1,
        },
        {
            "bar_id": 3,
            "source_processor": "dynamic_volume",
            "feature_A": 0,
            "feature_B": 1,
            "feature_C": 1,
        },
        {
            "bar_id": 4,
            "source_processor": "dynamic_volume",
            "feature_A": 1,
            "feature_B": 1,
            "feature_C": 1,
        },
    ]


if __name__ == "__main__":
    unittest.main()
