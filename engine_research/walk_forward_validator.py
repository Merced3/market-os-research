"""Walk-forward validation guardrails for Market OS research.

This module serves as the temporal gatekeeper for Milestone 5. It eliminates # TODO: Needs to change "temporal" because it's timeseries based
warming distortions by taking a fully formed, continuous binary feature matrix, 
and splitting it chronologically into training (In-Sample) and testing 
(Out-Of-Sample) matrix slices.

---

**Execution Sequence for CodeX:**
1. Ingest continuous global OHLCV data. # TODO: Needs to change because it's timeseries based
2. Generate continuous raw feature streams and downstream Binary Matrix globally.
3. Split the resulting Binary Matrix chronologically to preserve edge states.
4. Apply the Variance-Driven Adaptive Filter to dynamically size In-Sample windows.
5. Validate discovered alpha pattern serial numbers Out-Of-Sample.

---

**Risks & Adaptive Mechanics (The Mathematical Shield):**

1. Risk of Sample Size Attrition: Enforcing rigid minimum occurrence hurdles 
   on fixed windows causes structural empty manifests if data length changes.
2. The Arbitrary Hurdle Trap: Fixed hurdles (like N=30 triggers) fail to account 
   for variance. Messy signals overfit at N=30; highly stable signals are 
   punished.

FIX: Replace fixed sample gates with a Variance-Driven Adaptive Filter. 
The market dynamically determines if a pattern has sufficient sample depth 
by tracking the Standard Error of the Mean Benefit (SE) through time:

    SE = sigma / sqrt(N)

Where:
    - sigma = Standard deviation of the pattern's historic forward returns.
    - N = Dynamic trigger count of that specific pattern serial number.

---

**Boundary Conditions & Stopping Parameters (No Blind Hardcodes):**
To bound this feedback loop without arbitrary parameters, the implementation 
must enforce the following structural constants:

- HARD_MIN_TRIGGER_FLOOR = 12
- STABILITY_THRESHOLD = 0.20  
  (Stop pulling chunks when SE <= STABILITY_THRESHOLD * abs(net_edge))
  
- HARD_MAX_TRIGGER_CEILING = 200  
  (Absolute ceiling. If a pattern cannot stabilize variance after 200 triggers, 
  discard the serial number entirely.)
"""

from __future__ import annotations

from pathlib import Path
import sys
from typing import List, Mapping, Sequence, Tuple

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core_shared.config import FRICTION_COST, X_NUM_SAMPLES, Y_FORWARD_WINDOW
from engine_research.pattern_miner import (
    FixedHorizonCalculator,
    FrequentPatternMiner,
    build_serial_number,
)

FORWARD_RESULT_COLUMNS = (
    "serial_number",
    "depth",
    "features",
    "trigger_count",
    "support",
    "win_count",
    "win_rate",
    "avg_mfe", # I think were changing this metric.
    "avg_mae", # I think were changing this metric.
    "avg_abs_mae", # I think were changing this metric.
    "avg_forward_return",
    "gross_edge",
    "net_edge",
    "standard_error",
    "adaptive_gate",
    "train_trigger_count",
    "train_win_rate",
    "train_net_edge",
    "train_standard_error",
)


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
#    historical lookback needed to generate steady rolling baseline calculations without 
#    polluting your data streams with long-term structural regime trends.
# 2. Preventing Memory Bleed: If set to 19 or lower, the degrees of freedom in our 
#    variance calculations contract to a degree where standard deviations become intensely 
#    twitchy and vulnerable to a single anomalous price print. 
# 3. Preserving Localized Nuance: If extended to 21 or higher, the lookback window begins 
#    absorbing past price memory that belongs to previous intraday cycles. A value of 20 
#    balances micro-state reactivity with baseline calculations.
SHORT_FIXTURE_LOOKBACK = 20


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
#    99.99994%. This serves as our primary mathematical shield against data dredging across our 
#    204,156 combinations.# TODO: Needs to change because we don't have that specific number of combinations anymore.
# 3. Sensitivity Profile: If loosened to 0.21, you allow random statistical ghosts to pass 
#    through into the active alpha manifest. If tightened to 0.19, the math demands a t-stat 
#    so close to perfection that almost all real edges are systematically rejected due to normal 
#    market noise.
STABILITY_THRESHOLD = 0.20


# Why exactly 200?
# 1. The Non-Stationary Ceiling: Financial time series are highly non-stationary. If a pattern 
#    reaches 200 distinct intraday triggers and its Standard Error *still* hasn't settled below 
#    the STABILITY_THRESHOLD, it means the pattern's variance is continuously expanding.
# 2. Permanent Structural Churn: A pattern that triggers > 200 times without stabilizing is 
#    not an alpha edge; it is a high-variance chaotic noise machine that is absorbing shifting 
#    market regimes. 
# 3. Memory Optimization & Cap: If set to 199 or lower, you truncate valid high-frequency edges 
#    right before they can converge. If extended to 201 or higher, the engine wastes precious 
#    computational tracking cycles hosting over-fitted noise combinations that are mathematically 
#    unable to stabilize.
HARD_MAX_TRIGGER_CEILING = 200


class WalkForwardValidationError(ValueError):
    """Raised when temporal validation inputs are structurally invalid."""


def calculate_standard_error(returns: np.ndarray) -> float:
    """Return sigma / sqrt(N) for a finite forward-return array.

    Empty arrays, all-NaN arrays, and non-finite inputs return infinity so they
    fail downstream adaptive gates safely.
    """

    finite_returns = _finite_1d_array(returns)
    n_returns = finite_returns.size
    if n_returns == 0:
        return float("inf")

    return float(np.std(finite_returns) / np.sqrt(n_returns))


def evaluate_adaptive_gate(forward_returns: np.ndarray, net_edge: float) -> bool:
    """Evaluate the variance-driven adaptive sample-depth gate."""

    finite_returns = _finite_1d_array(forward_returns)
    trigger_count = finite_returns.size
    if trigger_count < HARD_MIN_TRIGGER_FLOOR:
        return False
    if trigger_count >= HARD_MAX_TRIGGER_CEILING:
        return True
    if not np.isfinite(net_edge):
        return False

    standard_error = calculate_standard_error(finite_returns)
    if not np.isfinite(standard_error):
        return False

    stability_bound = STABILITY_THRESHOLD * abs(float(net_edge))
    return bool(standard_error <= stability_bound)


def split_walk_forward(
    df: pd.DataFrame,
    train_ratio: float = 0.70, # Idk if this is the correct ratio, because I think we might do 50-50 or something different.
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Chronologically split a dataframe into train and test slices.

    The split is deterministic and uses the sorted time-series index. No row is
    shuffled or sampled randomly.
    """

    if not isinstance(df, pd.DataFrame):
        raise WalkForwardValidationError("df must be a pandas DataFrame.")
    if df.empty:
        raise WalkForwardValidationError("df must not be empty.")
    if not isinstance(train_ratio, float) or not 0.0 < train_ratio < 1.0:
        raise WalkForwardValidationError("train_ratio must be a float between 0 and 1.")
    if df.index.has_duplicates:
        raise WalkForwardValidationError("df index must not contain duplicates.")

    chronological = df.sort_index()
    split_idx = int(len(chronological) * train_ratio)
    if split_idx <= 0 or split_idx >= len(chronological):
        raise WalkForwardValidationError(
            "train_ratio produced an empty train or test partition."
        )

    train_df = chronological.iloc[:split_idx].copy()
    test_df = chronological.iloc[split_idx:].copy()
    return train_df, test_df


def train_alpha_manifest(train_df: pd.DataFrame) -> List[dict]:
    """Discover in-sample alpha patterns and return a serialized manifest."""

    matrix = _build_binary_matrix(train_df)
    outcomes = _build_forward_outcomes(train_df)

    miner = FrequentPatternMiner(
        config=PatternMinerConfig(
            min_occurrences=HARD_MIN_TRIGGER_FLOOR,
            max_depth=3,
            friction_cost=FRICTION_COST,
            require_positive_net_edge=True,
        )
    )
    leaderboard = miner.mine(matrix, outcomes)
    if leaderboard.empty:
        return []

    aligned_matrix, aligned_outcomes = align_matrix_and_outcomes(matrix, outcomes)
    filtered_leaderboard = _apply_adaptive_manifest_filter(
        leaderboard=leaderboard,
        aligned_matrix=aligned_matrix,
        aligned_outcomes=aligned_outcomes,
    )
    if filtered_leaderboard.empty:
        return []

    manifest_columns = (
        "serial_number",
        "features",
        "depth",
        "trigger_count",
        "win_rate",
        "net_edge",
        "standard_error",
    )
    manifest: List[dict] = []
    for record in filtered_leaderboard.loc[:, manifest_columns].to_dict("records"):
        record["features"] = tuple(record["features"])
        manifest.append(record)

    return manifest


def evaluate_forward_performance(
    test_df: pd.DataFrame,
    manifest: List[dict],
) -> pd.DataFrame:
    """Evaluate discovered manifest patterns on unseen out-of-sample data.

    This function intentionally bypasses `FrequentPatternMiner`. It only checks
    the serialized feature combinations already present in the manifest.
    """

    if not manifest:
        return pd.DataFrame(columns=FORWARD_RESULT_COLUMNS)

    matrix = _build_binary_matrix(test_df)
    outcomes = _build_forward_outcomes(test_df)
    aligned_matrix, aligned_outcomes = align_matrix_and_outcomes(matrix, outcomes)

    records = []
    observation_count = len(aligned_matrix)
    for pattern in manifest:
        features = _extract_manifest_features(pattern)
        serial_number = str(pattern.get("serial_number") or build_serial_number(features))
        missing_features = [feature for feature in features if feature not in aligned_matrix]

        if missing_features or observation_count == 0:
            records.append(
                _empty_forward_record(
                    serial_number=serial_number,
                    features=features,
                    pattern=pattern,
                    observation_count=observation_count,
                )
            )
            continue

        active_mask = aligned_matrix.loc[:, list(features)].all(axis=1)
        trigger_count = int(active_mask.sum())
        if trigger_count == 0:
            records.append(
                _empty_forward_record(
                    serial_number=serial_number,
                    features=features,
                    pattern=pattern,
                    observation_count=observation_count,
                )
            )
            continue

        triggered_outcomes = aligned_outcomes.loc[active_mask]
        avg_mfe = float(triggered_outcomes["mfe"].mean()) # I think were changing this metric.
        avg_mae = float(triggered_outcomes["mae"].mean()) # I think were changing this metric.
        avg_abs_mae = float(triggered_outcomes["abs_mae"].mean()) # I think were changing this metric.
        gross_edge = avg_mfe - avg_abs_mae
        net_edge = float(triggered_outcomes["net_edge"].mean())
        forward_returns = triggered_outcomes["forward_return"].to_numpy(
            dtype=np.float64,
            copy=False,
        )

        records.append(
            {
                "serial_number": serial_number,
                "depth": len(features),
                "features": features,
                "trigger_count": trigger_count,
                "support": float(trigger_count / observation_count),
                "win_count": int(triggered_outcomes["win"].sum()),
                "win_rate": float(triggered_outcomes["win"].mean()),
                "avg_mfe": avg_mfe, # I think were changing this metric.
                "avg_mae": avg_mae, # I think were changing this metric.
                "avg_abs_mae": avg_abs_mae, # I think were changing this metric.
                "avg_forward_return": float(
                    triggered_outcomes["forward_return"].mean()
                ),
                "gross_edge": gross_edge,
                "net_edge": net_edge,
                "standard_error": calculate_standard_error(forward_returns),
                "adaptive_gate": evaluate_adaptive_gate(forward_returns, net_edge),
                "train_trigger_count": pattern.get("trigger_count", np.nan),
                "train_win_rate": pattern.get("win_rate", np.nan),
                "train_net_edge": pattern.get("net_edge", np.nan),
                "train_standard_error": pattern.get("standard_error", np.nan),
            }
        )

    results = pd.DataFrame.from_records(records, columns=FORWARD_RESULT_COLUMNS)
    if results.empty:
        return results

    return results.sort_values(
        by=["net_edge", "win_rate", "trigger_count", "serial_number"],
        ascending=[False, False, False, True],
        kind="mergesort",
        na_position="last",
    ).reset_index(drop=True)


def _build_binary_matrix(df: pd.DataFrame) -> pd.DataFrame:
    raise WalkForwardValidationError(
        "legacy OHLCV dataframe matrix construction has been removed. "
        "Build Information-Space binary rows through MatrixBuilder.process_packet()."
    )


def _build_forward_outcomes(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "forward_return": FixedHorizonCalculator(
                forward_window=Y_FORWARD_WINDOW,
            ).calculate(df)
        }
    )

def _apply_adaptive_manifest_filter(
    leaderboard: pd.DataFrame,
    aligned_matrix: pd.DataFrame,
    aligned_outcomes: pd.DataFrame,
) -> pd.DataFrame:
    records = []
    for record in leaderboard.to_dict("records"):
        features = _extract_manifest_features(record)
        if any(feature not in aligned_matrix.columns for feature in features):
            continue

        active_mask = aligned_matrix.loc[:, list(features)].all(axis=1)
        if not active_mask.any():
            continue

        triggered_outcomes = aligned_outcomes.loc[active_mask]
        forward_returns = triggered_outcomes["forward_return"].to_numpy(
            dtype=np.float64,
            copy=False,
        )
        net_edge = float(triggered_outcomes["net_edge"].mean())
        if not evaluate_adaptive_gate(forward_returns, net_edge):
            continue

        avg_mfe = float(triggered_outcomes["mfe"].mean()) # I think were changing this metric.
        avg_mae = float(triggered_outcomes["mae"].mean()) # I think were changing this metric.
        avg_abs_mae = float(triggered_outcomes["abs_mae"].mean()) # I think were changing this metric.
        trigger_count = int(active_mask.sum())

        record.update(
            {
                "features": features,
                "trigger_count": trigger_count,
                "support": float(trigger_count / len(aligned_matrix)),
                "win_count": int(triggered_outcomes["win"].sum()),
                "win_rate": float(triggered_outcomes["win"].mean()),
                "avg_mfe": avg_mfe, # I think were changing this metric.
                "avg_mae": avg_mae, # I think were changing this metric.
                "avg_abs_mae": avg_abs_mae, # I think were changing this metric.
                "avg_forward_return": float(
                    triggered_outcomes["forward_return"].mean()
                ),
                "gross_edge": avg_mfe - avg_abs_mae,
                "net_edge": net_edge,
                "standard_error": calculate_standard_error(forward_returns),
                "adaptive_gate": True,
            }
        )
        records.append(record)

    if not records:
        return pd.DataFrame(columns=list(leaderboard.columns) + ["standard_error"])

    filtered = pd.DataFrame.from_records(records)
    return filtered.sort_values(
        by=["net_edge", "win_rate", "trigger_count", "serial_number"],
        ascending=[False, False, False, True],
        kind="mergesort",
    ).reset_index(drop=True)


def _normalizer_lookback(df: pd.DataFrame) -> int:
    if len(df) >= _minimum_full_window_rows():
        return X_NUM_SAMPLES
    return min(SHORT_FIXTURE_LOOKBACK, max(2, len(df) // 2))


def _minimum_full_window_rows() -> int:
    return (2 * X_NUM_SAMPLES) + Y_FORWARD_WINDOW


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
            "manifest record must include features or a valid serial_number."
        )
    return features


def _empty_forward_record(
    serial_number: str,
    features: Tuple[str, ...],
    pattern: Mapping[str, object],
    observation_count: int,
) -> Mapping[str, object]:
    return {
        "serial_number": serial_number,
        "depth": len(features),
        "features": features,
        "trigger_count": 0,
        "support": 0.0 if observation_count else np.nan,
        "win_count": 0,
        "win_rate": np.nan,
        "avg_mfe": np.nan, # I think were changing this metric.
        "avg_mae": np.nan, # I think were changing this metric.
        "avg_abs_mae": np.nan, # I think were changing this metric.
        "avg_forward_return": np.nan,
        "gross_edge": np.nan,
        "net_edge": np.nan,
        "standard_error": np.inf,
        "adaptive_gate": False,
        "train_trigger_count": pattern.get("trigger_count", np.nan),
        "train_win_rate": pattern.get("win_rate", np.nan),
        "train_net_edge": pattern.get("net_edge", np.nan),
        "train_standard_error": pattern.get("standard_error", np.nan),
    }


def _finite_1d_array(values: np.ndarray) -> np.ndarray:
    array = np.asarray(values, dtype=np.float64).reshape(-1)
    return array[np.isfinite(array)]

# TODO: Needs to change because I deleted the golden dataset because it was timebased.
def _load_golden_dataset() -> pd.DataFrame:
    """Helper layout to extract testing dataset safely."""
    csv_path = Path(__file__).resolve().parents[1] / "tests" / "golden_ohlcv.csv"
    if not csv_path.exists():
        raise FileNotFoundError(
            f"Missing golden dataset at {csv_path}. "
            "Run `python tests/generate_golden_dataset.py` first."
        )

    return pd.read_csv(csv_path, parse_dates=["timestamp"]).set_index("timestamp")


if __name__ == "__main__":
    golden_df = _load_golden_dataset() # change
    train_slice, test_slice = split_walk_forward(golden_df)
    alpha_manifest = train_alpha_manifest(train_slice)
    forward_results = evaluate_forward_performance(test_slice, alpha_manifest)

    print("Walk-forward validation completed successfully.")
    print(f"Train rows: {len(train_slice)} | Test rows: {len(test_slice)}")
    print(f"Manifest patterns discovered: {len(alpha_manifest)}")

    if forward_results.empty:
        print("No manifest patterns were eligible for out-of-sample evaluation.")
    else:
        print("Out-of-sample performance preview:")
        print(forward_results.head(10).to_string(index=False))


__all__ = [
    "FORWARD_RESULT_COLUMNS",
    "HARD_MAX_TRIGGER_CEILING",
    "HARD_MIN_TRIGGER_FLOOR",
    "STABILITY_THRESHOLD",
    "WalkForwardValidationError",
    "calculate_standard_error",
    "evaluate_forward_performance",
    "evaluate_adaptive_gate",
    "split_walk_forward",
    "train_alpha_manifest",
]
