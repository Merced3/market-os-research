"""In-memory binary feature matrix construction for Market OS research.

The normalizer produces continuous, unitless Z-score streams. This module maps
those streams into the six binary buckets defined in the white paper so the
research engine can evaluate feature combinations without retail thresholds.
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Dict, Iterable, Mapping, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from core_shared.normalizer import DynamicMathNormalizer, NormalizerConfig


DEFAULT_INDICATORS = ("VOLUME", "EMA", "RSI", "ATR", "MACD", "VWAP")
DEFAULT_TIMEFRAMES = ("1m", "5m", "15m")


@dataclass(frozen=True)
class ZScoreBucket:
    """One binary bucket over a continuous Z-score distribution."""

    name: str
    lower: Optional[float] = None
    upper: Optional[float] = None
    include_lower: bool = False
    include_upper: bool = False

    def mask(self, values: pd.DataFrame) -> pd.DataFrame:
        bucket_mask = pd.DataFrame(True, index=values.index, columns=values.columns)

        if self.lower is not None:
            if self.include_lower:
                bucket_mask &= values.ge(self.lower)
            else:
                bucket_mask &= values.gt(self.lower)

        if self.upper is not None:
            if self.include_upper:
                bucket_mask &= values.le(self.upper)
            else:
                bucket_mask &= values.lt(self.upper)

        return bucket_mask & values.notna()


Z_SCORE_BUCKETS: Tuple[ZScoreBucket, ...] = (
    ZScoreBucket("lt_neg2", upper=-2.0, include_upper=True),
    ZScoreBucket("lt_neg1", lower=-2.0, upper=-1.0, include_upper=True),
    ZScoreBucket("baseline", lower=-1.0, upper=1.0),
    ZScoreBucket("gt_1", lower=1.0, upper=2.0, include_lower=True),
    ZScoreBucket("gt_2", lower=2.0, upper=3.0, include_lower=True),
    ZScoreBucket("gt_3", lower=3.0, include_lower=True),
)


class MatrixBuilderInputError(ValueError):
    """Raised when normalized data cannot be converted into a valid matrix."""


@dataclass(frozen=True)
class MatrixBuilderConfig:
    """Configuration for building a synchronized binary feature matrix."""

    indicators: Tuple[str, ...] = DEFAULT_INDICATORS
    buckets: Tuple[ZScoreBucket, ...] = Z_SCORE_BUCKETS
    base_timeframe: Optional[str] = None
    alignment: str = "asof"
    drop_incomplete: bool = True
    dtype: str = "uint8"

    def __post_init__(self) -> None:
        if not self.indicators:
            raise MatrixBuilderInputError("indicators must not be empty.")
        if not self.buckets:
            raise MatrixBuilderInputError("buckets must not be empty.")
        if self.alignment not in {"asof", "inner", "outer"}:
            raise MatrixBuilderInputError(
                "alignment must be one of: asof, inner, outer."
            )
        if not _is_unsigned_integer_dtype(self.dtype):
            raise MatrixBuilderInputError("dtype must be an unsigned integer dtype.")


class BinaryMatrixBuilder:
    """Convert multi-timeframe OHLCV inputs into binary feature columns."""

    def __init__(
        self,
        normalizer: Optional[DynamicMathNormalizer] = None,
        normalizer_config: Optional[NormalizerConfig] = None,
        config: Optional[MatrixBuilderConfig] = None,
    ) -> None:
        if normalizer is not None and normalizer_config is not None:
            raise MatrixBuilderInputError(
                "Pass either normalizer or normalizer_config, not both."
            )

        self.normalizer = normalizer or DynamicMathNormalizer(config=normalizer_config)
        self.config = config or MatrixBuilderConfig()

    def build(self, frames_by_timeframe: Mapping[str, pd.DataFrame]) -> pd.DataFrame:
        """Build a synchronized binary matrix from raw OHLCV dataframes."""

        if not frames_by_timeframe:
            raise MatrixBuilderInputError("frames_by_timeframe must not be empty.")

        timeframes = _ordered_timeframes(frames_by_timeframe.keys())
        normalized_by_timeframe = self._normalize_timeframes(frames_by_timeframe, timeframes)
        synchronized = self._synchronize(normalized_by_timeframe, timeframes)

        z_columns = self.expected_z_score_columns(timeframes)
        missing = [column for column in z_columns if column not in synchronized.columns]
        if missing:
            raise MatrixBuilderInputError(
                "normalized frame is missing expected columns: " + ", ".join(missing)
            )

        z_scores = synchronized.loc[:, z_columns]
        if self.config.drop_incomplete:
            z_scores = z_scores.loc[z_scores.notna().all(axis=1)]

        return bucketize_z_scores(
            z_scores,
            buckets=self.config.buckets,
            dtype=self.config.dtype,
        )

    def expected_z_score_columns(self, timeframes: Sequence[str]) -> Tuple[str, ...]:
        """Return normalized source columns expected from the normalizer."""

        return tuple(
            f"{timeframe}_{indicator}_z"
            for timeframe in timeframes
            for indicator in self.config.indicators
        )

    def expected_matrix_columns(self, timeframes: Sequence[str]) -> Tuple[str, ...]:
        """Return final binary matrix columns in deterministic engine order."""

        return tuple(
            f"{timeframe}_{indicator}_{bucket.name}"
            for timeframe in timeframes
            for indicator in self.config.indicators
            for bucket in self.config.buckets
        )

    def expected_column_count(self, timeframes: Iterable[str]) -> int:
        """Return N = timeframes x indicators x Z-score buckets."""

        return len(tuple(timeframes)) * len(self.config.indicators) * len(
            self.config.buckets
        )

    def _normalize_timeframes(
        self,
        frames_by_timeframe: Mapping[str, pd.DataFrame],
        timeframes: Sequence[str],
    ) -> Dict[str, pd.DataFrame]:
        normalized: Dict[str, pd.DataFrame] = {}
        for timeframe in timeframes:
            normalized_frame = self.normalizer.normalize_frame(
                frames_by_timeframe[timeframe],
                timeframe=timeframe,
            )
            normalized[timeframe] = _sort_and_validate_index(
                normalized_frame, timeframe=timeframe
            )

        return normalized

    def _synchronize(
        self,
        normalized_by_timeframe: Mapping[str, pd.DataFrame],
        timeframes: Sequence[str],
    ) -> pd.DataFrame:
        if self.config.alignment == "inner":
            return pd.concat(
                [normalized_by_timeframe[timeframe] for timeframe in timeframes],
                axis=1,
                join="inner",
            )

        if self.config.alignment == "outer":
            return pd.concat(
                [normalized_by_timeframe[timeframe] for timeframe in timeframes],
                axis=1,
                join="outer",
            ).sort_index()

        base_timeframe = self.config.base_timeframe or timeframes[0]
        if base_timeframe not in normalized_by_timeframe:
            raise MatrixBuilderInputError(
                f"base_timeframe {base_timeframe!r} is not present in input data."
            )

        base_index = normalized_by_timeframe[base_timeframe].index
        aligned_frames = []
        for timeframe in timeframes:
            frame = normalized_by_timeframe[timeframe]
            aligned_frames.append(frame.reindex(base_index, method="ffill"))

        return pd.concat(aligned_frames, axis=1)


def build_binary_matrix(
    frames_by_timeframe: Mapping[str, pd.DataFrame],
    normalizer_config: Optional[NormalizerConfig] = None,
    matrix_config: Optional[MatrixBuilderConfig] = None,
) -> pd.DataFrame:
    """Convenience wrapper for building a Market OS binary matrix."""

    return BinaryMatrixBuilder(
        normalizer_config=normalizer_config,
        config=matrix_config,
    ).build(frames_by_timeframe)


def bucketize_z_scores(
    z_scores: pd.DataFrame,
    buckets: Sequence[ZScoreBucket] = Z_SCORE_BUCKETS,
    dtype: str = "uint8",
) -> pd.DataFrame:
    """Map normalized Z-score columns into flat binary bucket columns."""

    if not isinstance(z_scores, pd.DataFrame):
        raise MatrixBuilderInputError("z_scores must be a pandas DataFrame.")
    if z_scores.shape[1] == 0:
        return pd.DataFrame(index=z_scores.index, dtype=dtype)
    if not buckets:
        raise MatrixBuilderInputError("buckets must not be empty.")
    if not _is_unsigned_integer_dtype(dtype):
        raise MatrixBuilderInputError("dtype must be an unsigned integer dtype.")

    numeric_z_scores = z_scores.apply(pd.to_numeric, errors="coerce").astype("float64")
    bucket_frames = []

    for bucket in buckets:
        bucket_frame = bucket.mask(numeric_z_scores).astype(dtype, copy=False)
        bucket_frame.columns = [
            f"{_strip_z_suffix(column)}_{bucket.name}"
            for column in numeric_z_scores.columns
        ]
        bucket_frames.append(bucket_frame)

    return _order_bucket_columns(pd.concat(bucket_frames, axis=1), buckets)


def expected_market_os_column_count(
    timeframes: Sequence[str] = DEFAULT_TIMEFRAMES,
    indicators: Sequence[str] = DEFAULT_INDICATORS,
    buckets: Sequence[ZScoreBucket] = Z_SCORE_BUCKETS,
) -> int:
    """Return the white paper scaling count for the supplied dimensions."""

    return len(timeframes) * len(indicators) * len(buckets)


def _order_bucket_columns(
    matrix: pd.DataFrame,
    buckets: Sequence[ZScoreBucket],
) -> pd.DataFrame:
    source_ids = []
    seen_source_ids = set()
    for column in matrix.columns:
        source_id = _strip_bucket_suffix(column, buckets)
        if source_id not in seen_source_ids:
            source_ids.append(source_id)
            seen_source_ids.add(source_id)

    ordered_columns = [
        f"{source_id}_{bucket.name}"
        for source_id in source_ids
        for bucket in buckets
    ]

    return matrix.loc[:, ordered_columns]


def _strip_z_suffix(column: object) -> str:
    column_name = str(column)
    if column_name.endswith("_z"):
        return column_name[:-2]
    return column_name


def _strip_bucket_suffix(column: object, buckets: Sequence[ZScoreBucket]) -> str:
    column_name = str(column)
    for bucket in buckets:
        suffix = f"_{bucket.name}"
        if column_name.endswith(suffix):
            return column_name[: -len(suffix)]
    return column_name


def _ordered_timeframes(timeframes: Iterable[str]) -> Tuple[str, ...]:
    ordered_input = tuple(timeframes)
    if not ordered_input:
        raise MatrixBuilderInputError("at least one timeframe is required.")

    indexed_timeframes = list(enumerate(ordered_input))
    indexed_timeframes.sort(key=lambda item: (_timeframe_seconds(item[1]), item[0]))

    return tuple(timeframe for _, timeframe in indexed_timeframes)


def _timeframe_seconds(timeframe: str) -> float:
    match = re.fullmatch(r"\s*(\d+)\s*([smhdw])\s*", str(timeframe).lower())
    if not match:
        return float("inf")

    amount = int(match.group(1))
    unit = match.group(2)
    multipliers = {
        "s": 1,
        "m": 60,
        "h": 60 * 60,
        "d": 24 * 60 * 60,
        "w": 7 * 24 * 60 * 60,
    }

    return float(amount * multipliers[unit])


def _sort_and_validate_index(frame: pd.DataFrame, timeframe: str) -> pd.DataFrame:
    if frame.index.has_duplicates:
        raise MatrixBuilderInputError(
            f"{timeframe} normalized frame index contains duplicate timestamps."
        )

    if frame.index.is_monotonic_increasing:
        return frame

    return frame.sort_index()


def _is_unsigned_integer_dtype(dtype: str) -> bool:
    try:
        return np.dtype(dtype).kind == "u"
    except TypeError:
        return False


__all__ = [
    "DEFAULT_INDICATORS",
    "DEFAULT_TIMEFRAMES",
    "Z_SCORE_BUCKETS",
    "BinaryMatrixBuilder",
    "MatrixBuilderConfig",
    "MatrixBuilderInputError",
    "ZScoreBucket",
    "bucketize_z_scores",
    "build_binary_matrix",
    "expected_market_os_column_count",
]
