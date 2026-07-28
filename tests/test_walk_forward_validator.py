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

from engine_research.pattern_miner import FixedHorizonCalculator  # noqa: E402
from engine_research.walk_forward_validator import (  # noqa: E402
    HARD_MIN_TRIGGER_FLOOR,
    STABILITY_THRESHOLD,
    calculate_standard_error,
    evaluate_adaptive_gate,
    evaluate_forward_performance,
    split_walk_forward,
)


class WalkForwardValidatorTests(unittest.TestCase):
    def test_split_walk_forward_uses_sequential_rows_without_dates(self) -> None:
        bars = [{"bar_id": index, "close": float(index)} for index in range(10)]
        matrix_rows = [
            {"bar_id": index, "source_processor": "dynamic_volume", "feature_A": 1}
            for index in range(10)
        ]

        split = split_walk_forward(bars, matrix_rows, train_ratio=0.70)

        self.assertEqual([bar["bar_id"] for bar in split.train_bars], list(range(7)))
        self.assertEqual([bar["bar_id"] for bar in split.test_bars], [7, 8, 9])
        self.assertEqual(
            [row["bar_id"] for row in split.train_matrix_rows],
            list(range(7)),
        )
        self.assertEqual(
            [row["bar_id"] for row in split.test_matrix_rows],
            [7, 8, 9],
        )

    def test_standard_error_gate_accepts_stable_oos_pattern(self) -> None:
        returns = [1.0] * HARD_MIN_TRIGGER_FLOOR
        net_edge = 1.0

        self.assertEqual(calculate_standard_error(returns), 0.0)
        self.assertTrue(evaluate_adaptive_gate(returns, net_edge))

    def test_standard_error_gate_rejects_unstable_oos_pattern(self) -> None:
        returns = [20.0, -18.0] * (HARD_MIN_TRIGGER_FLOOR // 2)
        net_edge = sum(returns) / len(returns)
        standard_error = calculate_standard_error(returns)

        self.assertGreater(standard_error, STABILITY_THRESHOLD * abs(net_edge))
        self.assertFalse(evaluate_adaptive_gate(returns, net_edge))

    def test_evaluate_forward_performance_keeps_only_variance_stable_patterns(
        self,
    ) -> None:
        returns = [1.0] * 12 + [20.0, -18.0] * 6
        bars = _bars_from_forward_returns(returns)
        matrix_rows = []
        for index in range(len(bars)):
            matrix_rows.append(
                {
                    "bar_id": index,
                    "source_processor": "dynamic_volume",
                    "feature_gate": 1,
                    "feature_good": 1 if index < 12 else 0,
                    "feature_bad": 1 if 12 <= index < 24 else 0,
                }
            )

        alpha_manifest = pd.DataFrame(
            [
                {
                    "serial_number": "SR_feature_good__feature_gate",
                    "features": ("feature_good", "feature_gate"),
                    "depth": 2,
                    "support_count": 12,
                    "win_rate": 1.0,
                    "avg_forward_return": 1.0,
                },
                {
                    "serial_number": "SR_feature_bad__feature_gate",
                    "features": ("feature_bad", "feature_gate"),
                    "depth": 2,
                    "support_count": 12,
                    "win_rate": 0.5,
                    "avg_forward_return": 1.0,
                },
            ]
        )

        surviving = evaluate_forward_performance(
            test_bars=bars,
            test_matrix_rows=matrix_rows,
            alpha_manifest=alpha_manifest,
            outcome_calculator=FixedHorizonCalculator(forward_window=1),
        )

        self.assertEqual(
            list(surviving["serial_number"]),
            ["SR_feature_good__feature_gate"],
        )
        self.assertEqual(surviving.iloc[0]["oos_support_count"], 12)
        self.assertEqual(surviving.iloc[0]["oos_win_rate"], 1.0)
        self.assertEqual(surviving.iloc[0]["oos_net_edge"], 1.0)
        self.assertEqual(surviving.iloc[0]["oos_standard_error"], 0.0)


def _bars_from_forward_returns(returns: list[float]) -> list[dict]:
    closes = [100.0]
    for forward_return in returns:
        closes.append(closes[-1] + forward_return)

    return [
        {"bar_id": index, "close": close}
        for index, close in enumerate(closes)
    ]


if __name__ == "__main__":
    unittest.main()
