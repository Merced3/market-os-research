from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core_shared.normalizer import DynamicMathNormalizer, NormalizerConfig
from engine_research.matrix_builder import BinaryMatrixBuilder
from engine_research.pattern_miner import (
    ForwardOutcomeConfig,
    FrequentPatternMiner,
    PatternMinerConfig,
    build_forward_outcomes,
)


GOLDEN_DATA_PATH = Path(__file__).with_name("golden_ohlcv.csv")
GOLDEN_PATTERN_SERIAL = "SR_15m_EMA_gt_3__15m_RSI_gt_3"


def _load_golden_data() -> pd.DataFrame:
    if not GOLDEN_DATA_PATH.exists():
        raise FileNotFoundError(
            f"Missing golden dataset at {GOLDEN_DATA_PATH}. "
            "Run tests/generate_golden_dataset.py first."
        )

    df = pd.read_csv(GOLDEN_DATA_PATH, parse_dates=["timestamp"])
    return df.set_index("timestamp")


def _generate_random_data() -> pd.DataFrame:
    timestamps = pd.date_range(
        start="2026-06-01 09:30:00",
        periods=250,
        freq="1min",
    )

    rng = np.random.default_rng(42)
    close_prices = 350.0 + np.cumsum(rng.normal(0.0, 0.5, size=250))
    high_prices = close_prices + rng.uniform(0.1, 0.5, size=250)
    low_prices = close_prices - rng.uniform(0.1, 0.5, size=250)
    open_prices = close_prices - rng.normal(0.0, 0.2, size=250)
    volumes = rng.uniform(10_000, 50_000, size=250)

    return pd.DataFrame(
        {
            "open": open_prices,
            "high": high_prices,
            "low": low_prices,
            "close": close_prices,
            "volume": volumes,
        },
        index=timestamps,
    )


def run_end_to_end_test(df: pd.DataFrame) -> pd.DataFrame:
    print("=" * 60)
    print("STARTING SYSTEM INTEGRATION TEST FOR MARKET OS")
    print("=" * 60)
    print(f"\n[Step 1] Input dataframe received. Shape: {df.shape}")

    timeframe_inputs = {
        "1m": df,
        "5m": df,
        "15m": df,
    }

    print("\n[Step 2] Executing DynamicMathNormalizer...")
    norm_config = NormalizerConfig(lookback=20)
    normalizer = DynamicMathNormalizer(norm_config)
    normalizer.normalize_timeframes(timeframe_inputs)
    print("Normalization successful.")

    print("\n[Step 3] Constructing Binary Feature Matrix...")
    builder = BinaryMatrixBuilder(normalizer_config=norm_config)
    binary_matrix = builder.build(timeframe_inputs)
    print(f"Binary matrix built. Shape: {binary_matrix.shape}")

    if binary_matrix.shape[1] == 108:
        print("Schema verification passed: exactly 108 columns generated.")
    else:
        raise AssertionError(
            f"Schema verification failed: got {binary_matrix.shape[1]} columns "
            "instead of 108."
        )

    print("\n[Step 4] Extracting Forward Price Outcomes (Y-Labels)...")
    outcome_config = ForwardOutcomeConfig(forward_window=10, friction_cost=0.0005)
    outcomes_df = build_forward_outcomes(df, config=outcome_config)
    print(f"Outcomes calculated. Shape: {outcomes_df.shape}")

    print("\n[Step 5] Launching Vectorized Combinatorial Pattern Miner...")
    miner_config = PatternMinerConfig(min_occurrences=1, max_depth=3, chunk_size=4096)
    miner = FrequentPatternMiner(config=miner_config)

    num_features = binary_matrix.shape[1]
    true_combinations = miner.combination_count(num_features)
    print(
        "Mining all active Pairs and Triplets "
        f"(checking {true_combinations:,} combinations)..."
    )
    leaderboard = miner.mine(binary_matrix, outcomes_df)

    print("\n" + "=" * 60)
    print("INTEGRATION SUCCESS: FINAL MARKET OS LEADERBOARD PREVIEW")
    print("=" * 60)

    if leaderboard.empty:
        print("The leaderboard is empty. No combinations cleared Hurdle 1.")
    else:
        preview_columns = [
            "rank",
            "serial_number",
            "trigger_count",
            "win_rate",
            "gross_edge",
            "net_edge",
        ]
        print(leaderboard[preview_columns].head(10).to_string(index=False))
        print("=" * 60)

    return leaderboard


def _validate_pipeline_results(mode: str, leaderboard: pd.DataFrame) -> None:
    if mode == "random":
        print(
            "\nRandom walk execution completed successfully. "
            "Structural integrity verified."
        )
        return

    if leaderboard.empty:
        raise AssertionError("Golden mode expected at least one mined pattern.")

    pattern_row = leaderboard.loc[
        leaderboard["serial_number"].eq(GOLDEN_PATTERN_SERIAL)
    ]
    if pattern_row.empty:
        raise AssertionError(
            "Golden DIST assertion failed: missing engineered pattern "
            f"{GOLDEN_PATTERN_SERIAL}."
        )

    pattern = pattern_row.iloc[0]

    assert pattern["trigger_count"] == 1, (
        "Golden DIST assertion failed: expected trigger_count == 1, "
        f"got {pattern['trigger_count']}."
    )
    assert np.isclose(pattern["avg_mfe"], 0.02, atol=1e-12), (
        "Golden DIST assertion failed: expected avg_mfe == 0.02, "
        f"got {pattern['avg_mfe']}."
    )
    assert np.isclose(pattern["avg_mae"], -0.005, atol=1e-12), (
        "Golden DIST assertion failed: expected avg_mae == -0.005, "
        f"got {pattern['avg_mae']}."
    )
    assert np.isclose(pattern["net_edge"], 0.0145, atol=1e-12), (
        "Golden DIST assertion failed: expected net_edge == 0.0145, "
        f"got {pattern['net_edge']}."
    )

    print("\nGolden DIST assertion passed.")
    print(
        pattern_row[
            ["serial_number", "trigger_count", "avg_mfe", "avg_mae", "net_edge"]
        ].to_string(index=False)
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Run the Market OS end-to-end pipeline test."
    )
    parser.add_argument(
        "-m",
        "--mode",
        choices=("golden", "random"),
        default="golden",
        help="Dataset mode to test: golden loads tests/golden_ohlcv.csv, "
        "random generates a deterministic random walk.",
    )
    args = parser.parse_args()

    market_df = _load_golden_data() if args.mode == "golden" else _generate_random_data()
    result_leaderboard = run_end_to_end_test(market_df)
    _validate_pipeline_results(args.mode, result_leaderboard)
