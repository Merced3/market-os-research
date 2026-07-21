"""Batch combinatorial pattern mining for Market OS Information-Space data.

This module consumes completed Information Bars and synchronized binary matrix
rows. It does not calculate indicators, inspect clock-time candles, or own the
definition of forward outcomes. Y-axis labeling is delegated to an injected
`ForwardOutcomeCalculator` strategy, allowing fixed-horizon and volatility-scaled
Triple-Barrier labeling without changing the combinatorial engine.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
import itertools
from numbers import Real
from typing import Mapping, Sequence, Tuple

import numpy as np
import pandas as pd


LEADERBOARD_COLUMNS = (
    "rank",
    "serial_number",
    "depth",
    "features",
    "support_count",
    "win_count",
    "win_rate",
    "avg_forward_return",
)

METADATA_COLUMNS = frozenset(("bar_id", "source_processor"))


class PatternMinerInputError(ValueError):
    """Raised when Information-Space mining inputs are structurally invalid."""


class ForwardOutcomeCalculator(ABC):
    """Strategy interface for Y-axis forward outcome calculation."""

    @abstractmethod
    def calculate(self, bars_df: pd.DataFrame) -> pd.Series:
        """Return one forward outcome value per Information Bar row."""


@dataclass(frozen=True)
class FixedHorizonCalculator(ForwardOutcomeCalculator):
    """Simple future close-price difference over a row-count horizon."""

    forward_window: int

    def __post_init__(self) -> None:
        _require_positive_int(self.forward_window, "forward_window")

    def calculate(self, bars_df: pd.DataFrame) -> pd.Series:
        if "close" not in bars_df.columns:
            raise PatternMinerInputError("bars must include a close column.")

        close = pd.to_numeric(bars_df["close"], errors="coerce").astype("float64")
        return (close.shift(-self.forward_window) - close).rename("forward_outcome")


@dataclass(frozen=True)
class TripleBarrierCalculator(ForwardOutcomeCalculator):
    """Volatility-scaled first-touch labeling over Information-Space bars."""

    volatility_window: int = 100
    profit_multiplier: float = 2.0
    stop_multiplier: float = 1.0
    time_horizon: int = 30

    def __post_init__(self) -> None:
        _require_positive_int(self.volatility_window, "volatility_window")
        _require_positive_number(self.profit_multiplier, "profit_multiplier")
        _require_positive_number(self.stop_multiplier, "stop_multiplier")
        _require_positive_int(self.time_horizon, "time_horizon")

    def calculate(self, bars_df: pd.DataFrame) -> pd.Series:
        if "close" not in bars_df.columns:
            raise PatternMinerInputError("bars must include a close column.")

        close = pd.to_numeric(bars_df["close"], errors="coerce").astype("float64")
        rolling_std = close.diff().rolling(self.volatility_window).std()
        profit_target = self.profit_multiplier * rolling_std
        stop_target = self.stop_multiplier * rolling_std

        close_values = close.to_numpy(dtype="float64", copy=False)
        profit_values = profit_target.to_numpy(dtype="float64", copy=False)
        stop_values = stop_target.to_numpy(dtype="float64", copy=False)
        outcomes = np.full(close_values.shape, np.nan, dtype="float64")
        unresolved = (
            np.isfinite(close_values)
            & np.isfinite(profit_values)
            & np.isfinite(stop_values)
        )

        # Each iteration evaluates one future offset across every row at once.
        # Removing resolved rows from later offsets preserves first-touch order.
        for offset in range(1, self.time_horizon + 1):
            if offset >= close_values.size or not unresolved.any():
                break

            future_change = np.full(close_values.shape, np.nan, dtype="float64")
            future_change[:-offset] = (
                close_values[offset:] - close_values[:-offset]
            )
            finite_path = np.isfinite(future_change)
            profit_breach = (
                unresolved & finite_path & (future_change >= profit_values)
            )
            stop_breach = (
                unresolved
                & finite_path
                & ~profit_breach
                & (future_change <= -stop_values)
            )

            outcomes[profit_breach] = profit_values[profit_breach]
            outcomes[stop_breach] = -stop_values[stop_breach]
            unresolved &= ~(profit_breach | stop_breach)

        expiration_change = np.full(close_values.shape, np.nan, dtype="float64")
        if self.time_horizon < close_values.size:
            expiration_change[: -self.time_horizon] = (
                close_values[self.time_horizon :]
                - close_values[: -self.time_horizon]
            )
        expiration_rows = unresolved & np.isfinite(expiration_change)
        outcomes[expiration_rows] = expiration_change[expiration_rows]

        return pd.Series(
            outcomes,
            index=bars_df.index,
            name="forward_outcome",
            dtype="float64",
        )


class FrequentPatternMiner:
    """Exhaustively mine supported binary feature pairs and triplets."""

    def __init__(
        self,
        min_support: int,
        outcome_calculator: ForwardOutcomeCalculator,
    ) -> None:
        _require_positive_int(min_support, "min_support")
        if not isinstance(outcome_calculator, ForwardOutcomeCalculator):
            raise PatternMinerInputError(
                "outcome_calculator must implement ForwardOutcomeCalculator."
            )

        self.min_support = min_support
        self.outcome_calculator = outcome_calculator

    def mine_patterns(
        self,
        bars: Sequence[Mapping[str, object]],
        matrix_rows: Sequence[Mapping[str, object]],
    ) -> pd.DataFrame:
        """Return a leaderboard ranked by average forward Information-Space edge."""
        bars_df = _prepare_bars_frame(bars)
        matrix_df = _prepare_matrix_frame(matrix_rows)
        feature_columns = _binary_feature_columns(matrix_df)

        joined = bars_df.join(matrix_df.loc[:, feature_columns], how="inner")
        if joined.empty:
            return _empty_leaderboard()

        # The USB Port fires!
        joined["forward_outcome"] = self.outcome_calculator.calculate(joined)
        joined = joined.dropna(subset=["forward_outcome"])
        if joined.empty:
            return _empty_leaderboard()

        feature_frame = joined.loc[:, feature_columns]
        outcomes = joined["forward_outcome"].astype("float64")
        records = []

        for depth in (2, 3):
            if len(feature_columns) < depth:
                continue

            for features in itertools.combinations(feature_columns, depth):
                
                # *The Vectorized Dot-Product Mask*
                # We are using underlying C-based vectorized algebra here.
                active_mask = feature_frame.loc[:, list(features)].all(axis=1)
                support_count = int(active_mask.sum())
                if support_count < self.min_support:
                    continue
                # Reason why we do this is because a common for-loop would
                # take days to compute large combinations (500k rows of 
                # data). It stacks the columns and multiplies the binary 
                # bits simultaneously across the entire array in a fraction 
                # of a second. This is how high-frequency prop shops compute 
                # exhaustive searches so fast.


                triggered_outcomes = outcomes.loc[active_mask]
                win_count = int(triggered_outcomes.gt(0.0).sum())
                records.append(
                    {
                        "serial_number": build_serial_number(features),
                        "depth": depth,
                        "features": tuple(features),
                        "support_count": support_count,
                        "win_count": win_count,
                        "win_rate": float(win_count / support_count),
                        "avg_forward_return": float(triggered_outcomes.mean()),
                    }
                )

        if not records:
            return _empty_leaderboard()

        leaderboard = pd.DataFrame.from_records(records)
        leaderboard = leaderboard.sort_values(
            by=["avg_forward_return", "win_rate", "support_count", "serial_number"],
            ascending=[False, False, False, True],
            kind="mergesort",
        ).reset_index(drop=True)
        leaderboard.insert(0, "rank", range(1, len(leaderboard) + 1))
        return leaderboard.loc[:, LEADERBOARD_COLUMNS]


def build_serial_number(features: Sequence[str]) -> str:
    """Create the unbiased serial-number mask for one feature combination."""

    return "SR_" + "__".join(str(feature) for feature in features)


def mine_patterns(
    bars: Sequence[Mapping[str, object]],
    matrix_rows: Sequence[Mapping[str, object]],
    min_support: int,
    outcome_calculator: ForwardOutcomeCalculator,
) -> pd.DataFrame:
    """Convenience wrapper around `FrequentPatternMiner.mine_patterns`."""

    return FrequentPatternMiner(
        min_support=min_support,
        outcome_calculator=outcome_calculator,
    ).mine_patterns(bars, matrix_rows)


def _prepare_bars_frame(
    bars: Sequence[Mapping[str, object]],
) -> pd.DataFrame:
    bars_df = _records_to_frame(bars, "bars")
    required = {"bar_id", "close"}
    missing = required.difference(bars_df.columns)
    if missing:
        raise PatternMinerInputError(
            "bars are missing required keys: " + ", ".join(sorted(missing))
        )

    bars_df["bar_id"] = _coerce_bar_id(bars_df["bar_id"], "bars")
    if bars_df["bar_id"].duplicated().any():
        raise PatternMinerInputError("bars contain duplicate bar_id values.")

    bars_df["close"] = pd.to_numeric(bars_df["close"], errors="coerce")
    if bars_df["close"].isna().any():
        raise PatternMinerInputError("bars close values must be numeric.")

    return bars_df.sort_values("bar_id").set_index("bar_id", drop=False)


def _prepare_matrix_frame(
    matrix_rows: Sequence[Mapping[str, object]],
) -> pd.DataFrame:
    matrix_df = _records_to_frame(matrix_rows, "matrix_rows")
    if "bar_id" not in matrix_df.columns:
        raise PatternMinerInputError("matrix_rows are missing required key: bar_id")

    matrix_df["bar_id"] = _coerce_bar_id(matrix_df["bar_id"], "matrix_rows")
    if matrix_df["bar_id"].duplicated().any():
        raise PatternMinerInputError("matrix_rows contain duplicate bar_id values.")

    matrix_df = matrix_df.sort_values("bar_id").set_index("bar_id", drop=False)
    feature_columns = _binary_feature_columns(matrix_df)
    if not feature_columns:
        raise PatternMinerInputError("matrix_rows must contain binary feature columns.")

    numeric_features = matrix_df.loc[:, feature_columns].apply(
        pd.to_numeric,
        errors="coerce",
    )
    if numeric_features.isna().any(axis=None):
        raise PatternMinerInputError("binary feature columns must be numeric 0/1.")
    if not numeric_features.isin([0, 1]).all(axis=None):
        raise PatternMinerInputError("binary feature columns must contain only 0 or 1.")

    matrix_df.loc[:, feature_columns] = numeric_features.astype("uint8")
    return matrix_df


def _binary_feature_columns(matrix_df: pd.DataFrame) -> Tuple[str, ...]:
    return tuple(
        str(column)
        for column in matrix_df.columns
        if str(column) not in METADATA_COLUMNS
    )


def _records_to_frame(
    records: Sequence[Mapping[str, object]],
    name: str,
) -> pd.DataFrame:
    if isinstance(records, (str, bytes)) or not isinstance(records, Sequence):
        raise PatternMinerInputError(
            f"{name} must be a sequence of dictionaries."
        )
    if not records:
        raise PatternMinerInputError(f"{name} must not be empty.")
    if not all(isinstance(record, Mapping) for record in records):
        raise PatternMinerInputError(f"{name} must contain only dictionaries.")

    return pd.DataFrame.from_records([dict(record) for record in records])


def _coerce_bar_id(values: pd.Series, source_name: str) -> pd.Series:
    bar_ids = pd.to_numeric(values, errors="coerce")
    if bar_ids.isna().any():
        raise PatternMinerInputError(f"{source_name} bar_id values must be numeric.")
    return bar_ids.astype("int64")


def _empty_leaderboard() -> pd.DataFrame:
    return pd.DataFrame(columns=LEADERBOARD_COLUMNS)


def _require_positive_int(value: int, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise PatternMinerInputError(f"{name} must be a positive integer.")


def _require_positive_number(value: float, name: str) -> None:
    if (
        not isinstance(value, Real)
        or isinstance(value, bool)
        or not np.isfinite(float(value))
        or value <= 0.0
    ):
        raise PatternMinerInputError(f"{name} must be a positive finite number.")


__all__ = [
    "FixedHorizonCalculator",
    "ForwardOutcomeCalculator",
    "FrequentPatternMiner",
    "LEADERBOARD_COLUMNS",
    "PatternMinerInputError",
    "TripleBarrierCalculator",
    "build_serial_number",
    "mine_patterns",
]
