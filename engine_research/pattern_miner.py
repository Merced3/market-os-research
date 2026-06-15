"""Frequent itemset mining and leaderboard ranking for Market OS.

The binary matrix contains unitless state nodes. This module evaluates dynamic
pairs and triplets of those nodes, assigns serial numbers, and ranks only the
combinations that clear the rolling sample-size hurdle.
"""

from __future__ import annotations

from dataclasses import dataclass
import itertools
import math
from typing import Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple, Union

import numpy as np
import pandas as pd


DEFAULT_MAX_FEATURES = 108
DEFAULT_MAX_DEPTH = 3
DEFAULT_MAX_DEPTH_COMBINATIONS = 204_156
DEFAULT_FRICTION_COST = 0.0005
LEADERBOARD_COLUMNS = (
    "rank",
    "serial_number",
    "depth",
    "features",
    "trigger_count",
    "support",
    "win_count",
    "win_rate",
    "avg_mfe",
    "avg_mae",
    "avg_abs_mae",
    "avg_forward_return",
    "gross_edge",
    "net_edge",
    "passed_hurdle_1",
    "passed_hurdle_2",
)


class PatternMinerInputError(ValueError):
    """Raised when matrix or outcome inputs cannot be mined safely."""


def _resolve_default_min_occurrences() -> int:
    try:
        from core_shared.config import X_NUM_SAMPLES
    except (ImportError, KeyError, TypeError, ValueError):
        return 100

    return int(X_NUM_SAMPLES)


@dataclass(frozen=True)
class PatternMinerConfig:
    """Configuration for the in-memory frequent itemset loop."""

    min_depth: int = 2
    max_depth: int = DEFAULT_MAX_DEPTH
    min_occurrences: int = _resolve_default_min_occurrences()
    max_features: int = DEFAULT_MAX_FEATURES
    max_depth_combinations: int = DEFAULT_MAX_DEPTH_COMBINATIONS
    chunk_size: int = 4096
    friction_cost: float = DEFAULT_FRICTION_COST
    sort_by: str = "net_edge"
    require_positive_net_edge: bool = False

    def __post_init__(self) -> None:
        _require_positive_int(self.min_depth, "min_depth")
        _require_positive_int(self.max_depth, "max_depth")
        _require_positive_int(self.min_occurrences, "min_occurrences")
        _require_positive_int(self.max_features, "max_features")
        _require_positive_int(self.max_depth_combinations, "max_depth_combinations")
        _require_positive_int(self.chunk_size, "chunk_size")
        _require_non_negative_float(self.friction_cost, "friction_cost")

        if self.min_depth > self.max_depth:
            raise PatternMinerInputError("min_depth must be <= max_depth.")
        if self.max_depth > DEFAULT_MAX_DEPTH:
            raise PatternMinerInputError("max_depth must not exceed K=3.")
        if self.sort_by not in {
            "net_edge",
            "gross_edge",
            "win_rate",
            "avg_forward_return",
            "avg_mfe",
        }:
            raise PatternMinerInputError(
                "sort_by must be one of: net_edge, gross_edge, win_rate, "
                "avg_forward_return, avg_mfe."
            )


@dataclass(frozen=True)
class ForwardOutcomeConfig:
    """Configuration for deriving Y-labels from base OHLCV data."""

    forward_window: int
    friction_cost: float = DEFAULT_FRICTION_COST
    close_column: str = "close"
    high_column: str = "high"
    low_column: str = "low"

    def __post_init__(self) -> None:
        _require_positive_int(self.forward_window, "forward_window")
        _require_non_negative_float(self.friction_cost, "friction_cost")


class FrequentPatternMiner:
    """Mine eligible pair/triplet serial numbers from a binary matrix."""

    def __init__(self, config: Optional[PatternMinerConfig] = None) -> None:
        self.config = config or PatternMinerConfig()

    def mine(
        self,
        matrix: pd.DataFrame,
        outcomes: Union[pd.Series, pd.DataFrame],
    ) -> pd.DataFrame:
        """Return a ranked leaderboard of eligible serial numbers."""

        prepared_matrix = prepare_binary_matrix(matrix)
        prepared_outcomes = prepare_outcomes(
            outcomes,
            friction_cost=self.config.friction_cost,
        )
        aligned_matrix, aligned_outcomes = align_matrix_and_outcomes(
            prepared_matrix,
            prepared_outcomes,
        )

        self._enforce_feature_bounds(aligned_matrix.shape[1])

        if aligned_matrix.empty:
            return _empty_leaderboard(
                n_features=aligned_matrix.shape[1],
                observation_count=0,
                config=self.config,
            )

        matrix_values = aligned_matrix.to_numpy(dtype=bool, copy=False)
        outcome_arrays = _OutcomeArrays.from_frame(aligned_outcomes)
        feature_names = tuple(str(column) for column in aligned_matrix.columns)

        records: List[Mapping[str, object]] = []
        for depth in range(self.config.min_depth, self.config.max_depth + 1):
            records.extend(
                self._mine_depth(
                    matrix_values=matrix_values,
                    outcome_arrays=outcome_arrays,
                    feature_names=feature_names,
                    depth=depth,
                )
            )

        leaderboard = pd.DataFrame.from_records(records, columns=LEADERBOARD_COLUMNS[1:])
        if leaderboard.empty:
            leaderboard = _empty_leaderboard(
                n_features=aligned_matrix.shape[1],
                observation_count=aligned_matrix.shape[0],
                config=self.config,
            )
        else:
            if self.config.require_positive_net_edge:
                leaderboard = leaderboard.loc[leaderboard["passed_hurdle_2"]].copy()
            leaderboard = _rank_leaderboard(leaderboard, self.config.sort_by)

        leaderboard.attrs.update(
            _leaderboard_attrs(
                n_features=aligned_matrix.shape[1],
                observation_count=aligned_matrix.shape[0],
                config=self.config,
            )
        )
        return leaderboard

    def combination_count(self, n_features: int) -> int:
        """Return total pair/triplet combinations checked by this miner."""

        self._enforce_feature_bounds(n_features)
        return sum(
            math.comb(n_features, depth)
            for depth in range(self.config.min_depth, self.config.max_depth + 1)
            if n_features >= depth
        )

    def _mine_depth(
        self,
        matrix_values: np.ndarray,
        outcome_arrays: "_OutcomeArrays",
        feature_names: Sequence[str],
        depth: int,
    ) -> List[Mapping[str, object]]:
        depth_records: List[Mapping[str, object]] = []

        for combo_chunk in _iter_index_combination_chunks(
            n_features=len(feature_names),
            depth=depth,
            chunk_size=self.config.chunk_size,
        ):
            active = _active_combination_matrix(matrix_values, combo_chunk)
            counts = active.sum(axis=0, dtype=np.int64)
            eligible_mask = counts >= self.config.min_occurrences
            if not eligible_mask.any():
                continue

            eligible_active = active[:, eligible_mask]
            eligible_combos = combo_chunk[eligible_mask]
            eligible_counts = counts[eligible_mask]
            depth_records.extend(
                _score_eligible_combinations(
                    active_matrix=eligible_active,
                    combinations=eligible_combos,
                    counts=eligible_counts,
                    outcome_arrays=outcome_arrays,
                    feature_names=feature_names,
                    observation_count=matrix_values.shape[0],
                    min_occurrences=self.config.min_occurrences,
                )
            )

        return depth_records

    def _enforce_feature_bounds(self, n_features: int) -> None:
        if n_features > self.config.max_features:
            raise PatternMinerInputError(
                f"matrix has {n_features} features; configured maximum is "
                f"{self.config.max_features}."
            )

        if n_features >= self.config.max_depth:
            max_depth_count = math.comb(n_features, self.config.max_depth)
            if max_depth_count > self.config.max_depth_combinations:
                raise PatternMinerInputError(
                    f"C({n_features}, {self.config.max_depth}) = {max_depth_count} "
                    f"exceeds configured max-depth pool "
                    f"{self.config.max_depth_combinations}."
                )


@dataclass(frozen=True)
class _OutcomeArrays:
    mfe: np.ndarray
    mae: np.ndarray
    abs_mae: np.ndarray
    forward_return: np.ndarray
    net_edge: np.ndarray
    win: np.ndarray

    @classmethod
    def from_frame(cls, outcomes: pd.DataFrame) -> "_OutcomeArrays":
        return cls(
            mfe=outcomes["mfe"].to_numpy(dtype=np.float64, copy=False),
            mae=outcomes["mae"].to_numpy(dtype=np.float64, copy=False),
            abs_mae=outcomes["abs_mae"].to_numpy(dtype=np.float64, copy=False),
            forward_return=outcomes["forward_return"].to_numpy(
                dtype=np.float64,
                copy=False,
            ),
            net_edge=outcomes["net_edge"].to_numpy(dtype=np.float64, copy=False),
            win=outcomes["win"].to_numpy(dtype=np.float64, copy=False),
        )


def mine_patterns(
    matrix: pd.DataFrame,
    outcomes: Union[pd.Series, pd.DataFrame],
    config: Optional[PatternMinerConfig] = None,
) -> pd.DataFrame:
    """Convenience wrapper returning a ranked serial-number leaderboard."""

    return FrequentPatternMiner(config=config).mine(matrix, outcomes)


def build_forward_outcomes(
    ohlcv: pd.DataFrame,
    config: ForwardOutcomeConfig,
) -> pd.DataFrame:
    """Build MFE/MAE based Y-labels from a base-timeframe OHLCV frame.

    The forward window excludes the current candle. MFE is clipped at zero,
    MAE is clipped at zero from above, and net edge applies the configured
    friction cost per trigger.
    """

    frame = _prepare_ohlc_frame(
        ohlcv,
        close_column=config.close_column,
        high_column=config.high_column,
        low_column=config.low_column,
    )
    close = frame[config.close_column]
    future_high = _forward_window_extreme(
        frame[config.high_column],
        window=config.forward_window,
        method="max",
    )
    future_low = _forward_window_extreme(
        frame[config.low_column],
        window=config.forward_window,
        method="min",
    )
    future_close = close.shift(-config.forward_window)

    raw_mfe = (future_high - close) / close
    raw_mae = (future_low - close) / close
    forward_return = (future_close - close) / close

    mfe = raw_mfe.clip(lower=0.0)
    mae = raw_mae.clip(upper=0.0)
    abs_mae = mae.abs()
    gross_edge = mfe - abs_mae
    net_edge = gross_edge - config.friction_cost

    return pd.DataFrame(
        {
            "mfe": mfe,
            "mae": mae,
            "abs_mae": abs_mae,
            "forward_return": forward_return,
            "gross_edge": gross_edge,
            "net_edge": net_edge,
            "win": net_edge.gt(0.0).astype("uint8"),
        },
        index=frame.index,
    )


def prepare_binary_matrix(matrix: pd.DataFrame) -> pd.DataFrame:
    """Validate a dense binary matrix and return it as uint8."""

    if not isinstance(matrix, pd.DataFrame):
        raise PatternMinerInputError("matrix must be a pandas DataFrame.")
    if matrix.columns.has_duplicates:
        raise PatternMinerInputError("matrix columns must be unique.")
    if matrix.shape[1] == 0:
        raise PatternMinerInputError("matrix must contain at least one feature column.")

    numeric = matrix.apply(pd.to_numeric, errors="coerce")
    if numeric.isna().any(axis=None):
        raise PatternMinerInputError("matrix contains NaN or non-numeric values.")

    values = numeric.to_numpy(copy=False)
    if not np.isin(values, [0, 1]).all():
        raise PatternMinerInputError("matrix values must be binary 0/1 states.")

    return numeric.astype("uint8", copy=False)


def prepare_outcomes(
    outcomes: Union[pd.Series, pd.DataFrame],
    friction_cost: float = DEFAULT_FRICTION_COST,
) -> pd.DataFrame:
    """Normalize supplied Y-labels into the miner's metric schema."""

    _require_non_negative_float(friction_cost, "friction_cost")

    if isinstance(outcomes, pd.Series):
        target = pd.to_numeric(outcomes, errors="coerce").astype("float64")
        return pd.DataFrame(
            {
                "mfe": target.clip(lower=0.0),
                "mae": target.clip(upper=0.0),
                "abs_mae": target.clip(upper=0.0).abs(),
                "forward_return": target,
                "gross_edge": target,
                "net_edge": target - friction_cost,
                "win": target.gt(friction_cost).astype("uint8"),
            },
            index=target.index,
        )

    if not isinstance(outcomes, pd.DataFrame):
        raise PatternMinerInputError("outcomes must be a pandas Series or DataFrame.")

    prepared = outcomes.copy()
    for column in ("forward_return", "abs_mae", "net_edge", "win"):
        prepared = _canonicalize_column_name(prepared, column)

    if "forward_return" not in prepared.columns:
        numeric_columns = prepared.select_dtypes(include=[np.number]).columns
        if len(numeric_columns) == 0:
            raise PatternMinerInputError(
                "outcomes must contain forward_return or at least one numeric column."
            )
        prepared["forward_return"] = prepared[numeric_columns[0]]

    prepared["forward_return"] = pd.to_numeric(
        prepared["forward_return"],
        errors="coerce",
    ).astype("float64")

    prepared = _ensure_outcome_column(
        prepared,
        source_name="mfe",
        fallback=prepared["forward_return"].clip(lower=0.0),
    )
    prepared = _ensure_outcome_column(
        prepared,
        source_name="mae",
        fallback=prepared["forward_return"].clip(upper=0.0),
    )
    prepared["abs_mae"] = (
        pd.to_numeric(prepared.get("abs_mae", prepared["mae"].abs()), errors="coerce")
        .astype("float64")
        .abs()
    )

    prepared["mfe"] = pd.to_numeric(prepared["mfe"], errors="coerce").astype("float64")
    prepared["mae"] = pd.to_numeric(prepared["mae"], errors="coerce").astype("float64")
    prepared["gross_edge"] = prepared["mfe"] - prepared["abs_mae"]

    if "net_edge" in prepared.columns:
        prepared["net_edge"] = pd.to_numeric(
            prepared["net_edge"],
            errors="coerce",
        ).astype("float64")
    else:
        prepared["net_edge"] = prepared["gross_edge"] - friction_cost

    if "win" in prepared.columns:
        win = pd.to_numeric(prepared["win"], errors="coerce").astype("float64")
        valid_win = win.dropna()
        if not np.isin(valid_win.to_numpy(copy=False), [0.0, 1.0]).all():
            raise PatternMinerInputError("win outcome values must be binary 0/1.")
        prepared["win"] = win
    else:
        prepared["win"] = prepared["net_edge"].gt(0.0).astype("float64")

    return prepared.loc[
        :,
        ("mfe", "mae", "abs_mae", "forward_return", "gross_edge", "net_edge", "win"),
    ]


def align_matrix_and_outcomes(
    matrix: pd.DataFrame,
    outcomes: pd.DataFrame,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Index-align matrix rows with valid forward Y-labels."""

    joined = matrix.join(outcomes, how="inner")
    outcome_columns = (
        "mfe",
        "mae",
        "abs_mae",
        "forward_return",
        "gross_edge",
        "net_edge",
        "win",
    )
    joined = joined.dropna(subset=outcome_columns)

    matrix_columns = matrix.columns
    return joined.loc[:, matrix_columns], joined.loc[:, outcome_columns]


def build_serial_number(features: Sequence[str]) -> str:
    """Create the unbiased serial-number mask for one combination."""

    return "SR_" + "__".join(str(feature) for feature in features)


def _score_eligible_combinations(
    active_matrix: np.ndarray,
    combinations: np.ndarray,
    counts: np.ndarray,
    outcome_arrays: _OutcomeArrays,
    feature_names: Sequence[str],
    observation_count: int,
    min_occurrences: int,
) -> List[Mapping[str, object]]:
    active_float = active_matrix.astype(np.float64, copy=False)

    sum_mfe = active_float.T @ outcome_arrays.mfe
    sum_mae = active_float.T @ outcome_arrays.mae
    sum_abs_mae = active_float.T @ outcome_arrays.abs_mae
    sum_forward_return = active_float.T @ outcome_arrays.forward_return
    sum_net_edge = active_float.T @ outcome_arrays.net_edge
    win_count = active_float.T @ outcome_arrays.win

    records: List[Mapping[str, object]] = []
    for row_number, combo in enumerate(combinations):
        count = int(counts[row_number])
        features = tuple(feature_names[index] for index in combo)
        avg_mfe = float(sum_mfe[row_number] / count)
        avg_mae = float(sum_mae[row_number] / count)
        avg_abs_mae = float(sum_abs_mae[row_number] / count)
        gross_edge = avg_mfe - avg_abs_mae
        net_edge = float(sum_net_edge[row_number] / count)

        records.append(
            {
                "serial_number": build_serial_number(features),
                "depth": len(features),
                "features": features,
                "trigger_count": count,
                "support": float(count / observation_count),
                "win_count": int(win_count[row_number]),
                "win_rate": float(win_count[row_number] / count),
                "avg_mfe": avg_mfe,
                "avg_mae": avg_mae,
                "avg_abs_mae": avg_abs_mae,
                "avg_forward_return": float(sum_forward_return[row_number] / count),
                "gross_edge": gross_edge,
                "net_edge": net_edge,
                "passed_hurdle_1": count >= min_occurrences,
                "passed_hurdle_2": net_edge > 0.0,
            }
        )

    return records


def _active_combination_matrix(matrix_values: np.ndarray, combo_chunk: np.ndarray) -> np.ndarray:
    if combo_chunk.shape[1] == 2:
        return matrix_values[:, combo_chunk[:, 0]] & matrix_values[:, combo_chunk[:, 1]]

    if combo_chunk.shape[1] == 3:
        return (
            matrix_values[:, combo_chunk[:, 0]]
            & matrix_values[:, combo_chunk[:, 1]]
            & matrix_values[:, combo_chunk[:, 2]]
        )

    active = np.ones((matrix_values.shape[0], combo_chunk.shape[0]), dtype=bool)
    for position in range(combo_chunk.shape[1]):
        active &= matrix_values[:, combo_chunk[:, position]]
    return active


def _iter_index_combination_chunks(
    n_features: int,
    depth: int,
    chunk_size: int,
) -> Iterator[np.ndarray]:
    chunk: List[Tuple[int, ...]] = []
    for combo in itertools.combinations(range(n_features), depth):
        chunk.append(combo)
        if len(chunk) == chunk_size:
            yield np.asarray(chunk, dtype=np.int32)
            chunk = []

    if chunk:
        yield np.asarray(chunk, dtype=np.int32)


def _rank_leaderboard(leaderboard: pd.DataFrame, sort_by: str) -> pd.DataFrame:
    sorted_board = leaderboard.sort_values(
        by=[sort_by, "win_rate", "trigger_count", "serial_number"],
        ascending=[False, False, False, True],
        kind="mergesort",
    ).reset_index(drop=True)
    sorted_board.insert(0, "rank", np.arange(1, len(sorted_board) + 1, dtype=np.int64))

    return sorted_board.loc[:, LEADERBOARD_COLUMNS]


def _empty_leaderboard(
    n_features: int,
    observation_count: int,
    config: PatternMinerConfig,
) -> pd.DataFrame:
    leaderboard = pd.DataFrame(columns=LEADERBOARD_COLUMNS)
    leaderboard.attrs.update(
        _leaderboard_attrs(
            n_features=n_features,
            observation_count=observation_count,
            config=config,
        )
    )
    return leaderboard


def _leaderboard_attrs(
    n_features: int,
    observation_count: int,
    config: PatternMinerConfig,
) -> Mapping[str, object]:
    max_depth_count = (
        math.comb(n_features, config.max_depth)
        if n_features >= config.max_depth
        else 0
    )
    total_checked = sum(
        math.comb(n_features, depth)
        for depth in range(config.min_depth, config.max_depth + 1)
        if n_features >= depth
    )

    return {
        "n_features": n_features,
        "observation_count": observation_count,
        "min_occurrences": config.min_occurrences,
        "min_depth": config.min_depth,
        "max_depth": config.max_depth,
        "max_depth_combination_count": max_depth_count,
        "total_combination_count": total_checked,
    }


def _ensure_outcome_column(
    frame: pd.DataFrame,
    source_name: str,
    fallback: pd.Series,
) -> pd.DataFrame:
    frame = _canonicalize_column_name(frame, source_name)
    if source_name in frame.columns:
        return frame

    frame[source_name] = fallback
    return frame


def _canonicalize_column_name(frame: pd.DataFrame, source_name: str) -> pd.DataFrame:
    lower_to_original = {str(column).lower(): column for column in frame.columns}
    if source_name in lower_to_original:
        original = lower_to_original[source_name]
        if original != source_name:
            return frame.rename(columns={original: source_name})
        return frame
    return frame


def _forward_window_extreme(series: pd.Series, window: int, method: str) -> pd.Series:
    shifted = pd.to_numeric(series, errors="coerce").astype("float64").shift(-1)
    rolling = shifted.rolling(window=window, min_periods=window)
    if method == "max":
        return rolling.max().shift(-(window - 1))
    if method == "min":
        return rolling.min().shift(-(window - 1))

    raise PatternMinerInputError("method must be either max or min.")


def _prepare_ohlc_frame(
    ohlcv: pd.DataFrame,
    close_column: str,
    high_column: str,
    low_column: str,
) -> pd.DataFrame:
    if not isinstance(ohlcv, pd.DataFrame):
        raise PatternMinerInputError("ohlcv must be a pandas DataFrame.")

    lower_to_original = {str(column).lower(): column for column in ohlcv.columns}
    required = (close_column, high_column, low_column)
    missing = [column for column in required if column.lower() not in lower_to_original]
    if missing:
        raise PatternMinerInputError(
            "ohlcv is missing required columns: " + ", ".join(missing)
        )

    rename_map = {
        lower_to_original[close_column.lower()]: close_column,
        lower_to_original[high_column.lower()]: high_column,
        lower_to_original[low_column.lower()]: low_column,
    }
    frame = ohlcv.rename(columns=rename_map).loc[:, required].copy()
    for column in required:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")

    return frame


def _require_positive_int(value: int, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise PatternMinerInputError(f"{name} must be a positive integer.")


def _require_non_negative_float(value: float, name: str) -> None:
    if not isinstance(value, (int, float)) or isinstance(value, bool) or value < 0:
        raise PatternMinerInputError(f"{name} must be a non-negative number.")


__all__ = [
    "DEFAULT_FRICTION_COST",
    "DEFAULT_MAX_DEPTH",
    "DEFAULT_MAX_DEPTH_COMBINATIONS",
    "DEFAULT_MAX_FEATURES",
    "LEADERBOARD_COLUMNS",
    "ForwardOutcomeConfig",
    "FrequentPatternMiner",
    "PatternMinerConfig",
    "PatternMinerInputError",
    "align_matrix_and_outcomes",
    "build_forward_outcomes",
    "build_serial_number",
    "mine_patterns",
    "prepare_binary_matrix",
    "prepare_outcomes",
]
