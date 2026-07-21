"""Information-Space walk-forward validation guardrails for Market OS.

This module validates pattern serial numbers across sequential, unseen
Information-Space rows. It does not split by dates, inspect clock-time indexes,
calculate legacy MFE/MAE statistics, or rebuild feature matrices from OHLCV
bars. It accepts completed Information Bars and already-discretized binary
matrix rows, preserving the single unified row timeline demanded by the
whitepaper.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Mapping, Sequence, Tuple

import numpy as np
import pandas as pd

from engine_research.pattern_miner import (
    ForwardOutcomeCalculator,
    FrequentPatternMiner,
    build_serial_number,
)


OOS_ALPHA_COLUMNS = (
    "rank",
    "serial_number",
    "depth",
    "features",
    "oos_support_count",
    "oos_win_count",
    "oos_win_rate",
    "oos_net_edge",
    "oos_standard_error",
    "variance_gate",
    "train_support_count",
    "train_win_rate",
    "train_avg_forward_return",
)

METADATA_COLUMNS = frozenset(("bar_id", "source_processor"))


# =======================================================================================
# SYSTEMATIC RESEARCH ENGINE PARAMETERS & PARAMETER ARCHITECTURE POLICIES
# =======================================================================================
# These settings dictate the mathematical rules for strategy survival. Altering these
# integers shifts the structural behavior of the validation layers. Below is the full
# conceptual "Why" behind their specific constraints. This description serves as a
# reference for my bad memory and a guide for future researchers who want to understand
# the rationale behind these parameters without having to reverse-engineer the math from
# the code itself.
# =======================================================================================

# Why exactly 20?
# 1. Statistical Warming Horizon: This setting represents the absolute bare minimum
#    Information-Space row lookback needed to generate steady rolling baseline
#    calculations without polluting your data streams with long-term structural regime
#    trends.
# 2. Preventing Memory Bleed: If set to 19 or lower, the degrees of freedom in our
#    variance calculations contract to a degree where standard deviations become intensely
#    twitchy and vulnerable to a single anomalous price print.
# 3. Preserving Localized Nuance: If extended to 21 or higher, the lookback window begins
#    absorbing past price memory that belongs to previous volume-bar regimes. A value of
#    20 balances micro-state reactivity with baseline calculations.
INFORMATION_SPACE_WARMUP_FLOOR = 20


# Why exactly 12?
# 1. The Degrees-of-Freedom Floor: When computing the standard deviation (sigma) of a
#    pattern's trailing forward returns, our denominator uses Bessel's correction (N - 1).
#    At N = 12 triggers, our denominator is 11.
# 2. Statistical Instability Below 12: If dropped to 11 or below, the sample pool is so
#    deprived of data points that standard error calculations fluctuate wildly. A single
#    random distribution outlier can completely skew the results.
# 3. Efficiency vs. Exclusion: If raised to 13 or higher, the gate becomes excessively
#    punitive, prematurely killing highly unique, fast-acting patterns before they ever
#    have the chance to accumulate sufficient statistical data to prove their structural edge.
HARD_MIN_TRIGGER_FLOOR = 12


# Why exactly 0.20?
# 1. The 5x T-Statistic Rule: Enforcing a stability threshold of 0.20 dictates that standard
#    error (SE) cannot exceed 20% of the pattern's absolute calculated Net Edge. Mathematically,
#    this forces the signal-to-noise ratio to maintain a strict minimum t-statistic of >= 5.0.
# 2. Strict Confidence Boundary: A t-statistic of 5.0 translates to a confidence level of
#    99.99994%. This serves as our primary mathematical shield against data dredging across
#    large pair/triplet combination pools.
# 3. Sensitivity Profile: If loosened to 0.21, you allow random statistical ghosts to pass
#    through into the active alpha manifest. If tightened to 0.19, the math demands a t-stat
#    so close to perfection that almost all real edges are systematically rejected due to normal
#    market noise.
STABILITY_THRESHOLD = 0.20


# Why exactly 200?
# 1. The Non-Stationary Ceiling: Financial streams are highly non-stationary. If a pattern
#    reaches 200 distinct Information-Space triggers and its Standard Error still has not
#    settled below the STABILITY_THRESHOLD, it means the pattern's variance is continuously
#    expanding.
# 2. Permanent Structural Churn: A pattern that triggers > 200 times without stabilizing is
#    not an alpha edge; it is a high-variance chaotic noise machine that is absorbing shifting
#    market regimes.
# 3. Memory Optimization & Cap: If set to 199 or lower, you truncate valid high-frequency edges
#    right before they can converge. If extended to 201 or higher, the engine wastes precious
#    computational tracking cycles hosting over-fitted noise combinations that are mathematically
#    unable to stabilize.
HARD_MAX_TRIGGER_CEILING = 200


class WalkForwardValidationError(ValueError):
    """Raised when Information-Space validation inputs are structurally invalid."""


@dataclass(frozen=True)
class WalkForwardSplit:
    """Sequential in-sample and out-of-sample Information-Space slices."""

    train_bars: List[dict]
    train_matrix_rows: List[dict]
    test_bars: List[dict]
    test_matrix_rows: List[dict]


def split_walk_forward(
    bars: Sequence[Mapping[str, object]],
    matrix_rows: Sequence[Mapping[str, object]],
    train_ratio: float = 0.70,
) -> WalkForwardSplit:
    """Split synchronized Information-Space rows without using dates."""

    _validate_synchronized_records(bars, matrix_rows)
    if not isinstance(train_ratio, (int, float)) or isinstance(train_ratio, bool):
        raise WalkForwardValidationError("train_ratio must be numeric.")
    if not 0.0 < float(train_ratio) < 1.0:
        raise WalkForwardValidationError("train_ratio must be between 0 and 1.")

    split_index = int(len(bars) * float(train_ratio))
    if split_index <= 0 or split_index >= len(bars):
        raise WalkForwardValidationError(
            "train_ratio produced an empty train or test partition."
        )

    return WalkForwardSplit(
        train_bars=[dict(record) for record in bars[:split_index]],
        train_matrix_rows=[dict(record) for record in matrix_rows[:split_index]],
        test_bars=[dict(record) for record in bars[split_index:]],
        test_matrix_rows=[dict(record) for record in matrix_rows[split_index:]],
    )


def train_alpha_manifest(
    train_bars: Sequence[Mapping[str, object]],
    train_matrix_rows: Sequence[Mapping[str, object]],
    min_support: int,
    outcome_calculator: ForwardOutcomeCalculator,
) -> pd.DataFrame:
    """Run the `README.md` Active Sprint Task 4 miner on the in-sample Information-Space slice."""

    return FrequentPatternMiner(
        min_support=min_support,
        outcome_calculator=outcome_calculator,
    ).mine_patterns(train_bars, train_matrix_rows)


def evaluate_forward_performance(
    test_bars: Sequence[Mapping[str, object]],
    test_matrix_rows: Sequence[Mapping[str, object]],
    alpha_manifest: pd.DataFrame,
    outcome_calculator: ForwardOutcomeCalculator,
) -> pd.DataFrame:
    """Validate mined serial numbers against unseen out-of-sample rows."""

    _validate_synchronized_records(test_bars, test_matrix_rows)
    if not isinstance(alpha_manifest, pd.DataFrame):
        raise WalkForwardValidationError("alpha_manifest must be a pandas DataFrame.")
    if not isinstance(outcome_calculator, ForwardOutcomeCalculator):
        raise WalkForwardValidationError(
            "outcome_calculator must implement ForwardOutcomeCalculator."
        )
    if alpha_manifest.empty:
        return _empty_oos_manifest()

    bars_df = _prepare_bars_frame(test_bars)
    matrix_df = _prepare_matrix_frame(test_matrix_rows)
    feature_columns = _binary_feature_columns(matrix_df)
    joined = bars_df.join(matrix_df.loc[:, feature_columns], how="inner")
    if joined.empty:
        return _empty_oos_manifest()

    joined["forward_outcome"] = outcome_calculator.calculate(joined)
    joined = joined.dropna(subset=["forward_outcome"])
    if joined.empty:
        return _empty_oos_manifest()

    records = []
    for pattern in alpha_manifest.to_dict("records"):
        features = _extract_manifest_features(pattern)
        missing_features = [feature for feature in features if feature not in joined]
        if missing_features:
            continue

        active_mask = joined.loc[:, list(features)].all(axis=1)
        triggered_returns = joined.loc[active_mask, "forward_outcome"]
        forward_returns = _finite_1d_array(triggered_returns.to_numpy(dtype="float64"))
        if forward_returns.size == 0:
            continue

        net_edge = float(np.mean(forward_returns))
        standard_error = calculate_standard_error(forward_returns)
        if not evaluate_adaptive_gate(forward_returns, net_edge):
            continue

        win_count = int(np.sum(forward_returns > 0.0))
        support_count = int(forward_returns.size)
        records.append(
            {
                "serial_number": str(
                    pattern.get("serial_number") or build_serial_number(features)
                ),
                "depth": int(pattern.get("depth", len(features))),
                "features": features,
                "oos_support_count": support_count,
                "oos_win_count": win_count,
                "oos_win_rate": float(win_count / support_count),
                "oos_net_edge": net_edge,
                "oos_standard_error": standard_error,
                "variance_gate": True,
                "train_support_count": pattern.get("support_count", np.nan),
                "train_win_rate": pattern.get("win_rate", np.nan),
                "train_avg_forward_return": pattern.get(
                    "avg_forward_return",
                    np.nan,
                ),
            }
        )

    if not records:
        return _empty_oos_manifest()

    manifest = pd.DataFrame.from_records(records)
    manifest = manifest.sort_values(
        by=["oos_net_edge", "oos_win_rate", "oos_support_count", "serial_number"],
        ascending=[False, False, False, True],
        kind="mergesort",
    ).reset_index(drop=True)
    manifest.insert(0, "rank", range(1, len(manifest) + 1))
    return manifest.loc[:, OOS_ALPHA_COLUMNS]


def calculate_standard_error(returns: np.ndarray) -> float:
    """Return sigma / sqrt(N) for finite Information-Space forward returns."""

    finite_returns = _finite_1d_array(returns)
    n_returns = finite_returns.size
    if n_returns == 0:
        return float("inf")

    ddof = 1 if n_returns > 1 else 0
    sigma = float(np.std(finite_returns, ddof=ddof))
    return float(sigma / np.sqrt(n_returns))


def evaluate_adaptive_gate(forward_returns: np.ndarray, net_edge: float) -> bool:
    """Evaluate the whitepaper variance gate for one pattern serial number."""

    finite_returns = _finite_1d_array(forward_returns)
    trigger_count = finite_returns.size
    if trigger_count < HARD_MIN_TRIGGER_FLOOR:
        return False
    if not np.isfinite(net_edge):
        return False

    standard_error = calculate_standard_error(finite_returns)
    if not np.isfinite(standard_error):
        return False

    # Enforce the whitepaper variance gate: SE <= 0.20 * abs(Net Edge)
    stability_bound = STABILITY_THRESHOLD * abs(float(net_edge))
    return bool(standard_error <= stability_bound)


def _validate_synchronized_records(
    bars: Sequence[Mapping[str, object]],
    matrix_rows: Sequence[Mapping[str, object]],
) -> None:
    if (
        isinstance(bars, (str, bytes))
        or not isinstance(bars, Sequence)
        or isinstance(matrix_rows, (str, bytes))
        or not isinstance(matrix_rows, Sequence)
    ):
        raise WalkForwardValidationError(
            "bars and matrix_rows must be sequences."
        )
    if not bars or not matrix_rows:
        raise WalkForwardValidationError("bars and matrix_rows must not be empty.")
    if len(bars) != len(matrix_rows):
        raise WalkForwardValidationError(
            "bars and matrix_rows must contain the same number of rows."
        )

    for index, (bar, row) in enumerate(zip(bars, matrix_rows)):
        if not isinstance(bar, Mapping) or not isinstance(row, Mapping):
            raise WalkForwardValidationError(
                "bars and matrix_rows must contain dictionaries."
            )
        if "bar_id" not in bar or "bar_id" not in row:
            raise WalkForwardValidationError("each bar and matrix row needs bar_id.")
        if int(bar["bar_id"]) != int(row["bar_id"]):
            raise WalkForwardValidationError(
                f"bar_id mismatch at sequential row {index}."
            )


def _prepare_bars_frame(
    bars: Sequence[Mapping[str, object]],
) -> pd.DataFrame:
    frame = pd.DataFrame.from_records([dict(bar) for bar in bars])
    if "bar_id" not in frame or "close" not in frame:
        raise WalkForwardValidationError("bars must include bar_id and close.")

    frame["bar_id"] = pd.to_numeric(frame["bar_id"], errors="coerce")
    frame["close"] = pd.to_numeric(frame["close"], errors="coerce")
    if frame[["bar_id", "close"]].isna().any(axis=None):
        raise WalkForwardValidationError("bar_id and close must be numeric.")
    if frame["bar_id"].duplicated().any():
        raise WalkForwardValidationError("bars contain duplicate bar_id values.")

    frame["bar_id"] = frame["bar_id"].astype("int64")
    return frame.set_index("bar_id", drop=False)


def _prepare_matrix_frame(
    matrix_rows: Sequence[Mapping[str, object]],
) -> pd.DataFrame:
    frame = pd.DataFrame.from_records([dict(row) for row in matrix_rows])
    if "bar_id" not in frame:
        raise WalkForwardValidationError("matrix_rows must include bar_id.")

    frame["bar_id"] = pd.to_numeric(frame["bar_id"], errors="coerce")
    if frame["bar_id"].isna().any():
        raise WalkForwardValidationError("matrix row bar_id values must be numeric.")
    if frame["bar_id"].duplicated().any():
        raise WalkForwardValidationError(
            "matrix_rows contain duplicate bar_id values."
        )

    frame["bar_id"] = frame["bar_id"].astype("int64")
    frame = frame.set_index("bar_id", drop=False)
    feature_columns = _binary_feature_columns(frame)
    if not feature_columns:
        raise WalkForwardValidationError("matrix_rows must include binary features.")

    numeric_features = frame.loc[:, feature_columns].apply(
        pd.to_numeric,
        errors="coerce",
    )
    if numeric_features.isna().any(axis=None):
        raise WalkForwardValidationError("binary features must be numeric.")
    if not numeric_features.isin([0, 1]).all(axis=None):
        raise WalkForwardValidationError("binary features must be 0/1.")

    frame.loc[:, feature_columns] = numeric_features.astype("uint8")
    return frame


def _binary_feature_columns(frame: pd.DataFrame) -> Tuple[str, ...]:
    return tuple(
        str(column)
        for column in frame.columns
        if str(column) not in METADATA_COLUMNS
    )


def _extract_manifest_features(pattern: Mapping[str, object]) -> Tuple[str, ...]:
    raw_features = pattern.get("features")
    if isinstance(raw_features, str):
        return tuple(feature for feature in raw_features.split("__") if feature)
    if isinstance(raw_features, Sequence):
        return tuple(str(feature) for feature in raw_features)

    serial_number = str(pattern.get("serial_number", ""))
    if serial_number.startswith("SR_"):
        serial_number = serial_number[3:]
    features = tuple(feature for feature in serial_number.split("__") if feature)
    if not features:
        raise WalkForwardValidationError(
            "manifest row must include features or a valid serial_number."
        )
    return features


def _finite_1d_array(values: np.ndarray) -> np.ndarray:
    array = np.asarray(values, dtype=np.float64).reshape(-1)
    return array[np.isfinite(array)]


def _empty_oos_manifest() -> pd.DataFrame:
    return pd.DataFrame(columns=OOS_ALPHA_COLUMNS)


__all__ = [
    "HARD_MAX_TRIGGER_CEILING",
    "HARD_MIN_TRIGGER_FLOOR",
    "INFORMATION_SPACE_WARMUP_FLOOR",
    "OOS_ALPHA_COLUMNS",
    "STABILITY_THRESHOLD",
    "WalkForwardSplit",
    "WalkForwardValidationError",
    "calculate_standard_error",
    "evaluate_adaptive_gate",
    "evaluate_forward_performance",
    "split_walk_forward",
    "train_alpha_manifest",
]
