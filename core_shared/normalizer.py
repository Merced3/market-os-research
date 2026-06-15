"""Dynamic math normalizer for unitless Market OS feature transforms.

This module is the extractor layer described in the research blueprint. It
turns raw OHLCV bars into continuous raw feature streams, then applies the
rolling Z-score standardization:

    Z = (x - rolling_mean(x, X)) / rolling_std(x, X)

Both rolling statistics use the exact same lookback window. Bucket boundaries
and binary matrix construction belong downstream in the evaluator layer.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Iterable, Mapping, Optional, Tuple, Union

import numpy as np
import pandas as pd


def _resolve_default_lookback() -> int:
    try:
        from core_shared.config import X_NUM_SAMPLES
    except (ImportError, KeyError, TypeError, ValueError):
        return 100

    return int(X_NUM_SAMPLES)


DEFAULT_LOOKBACK = _resolve_default_lookback()
REQUIRED_OHLCV_COLUMNS = ("open", "high", "low", "close", "volume")
FeatureFrame = Union[pd.Series, pd.DataFrame]


class NormalizerInputError(ValueError):
    """Raised when OHLCV input cannot be normalized safely."""


@dataclass(frozen=True)
class NormalizerConfig:
    """Configuration for raw feature extraction and rolling standardization.

    Indicator windows default to the standard Market OS sample window instead
    of fixed retail thresholds. The Z-score lookback always controls both the
    moving mean and the moving standard deviation.
    """

    lookback: int = DEFAULT_LOOKBACK
    ema_spans: Optional[Tuple[int, ...]] = None
    rsi_period: Optional[int] = None
    atr_period: Optional[int] = None
    macd_fast_span: Optional[int] = None
    macd_slow_span: Optional[int] = None
    macd_signal_span: Optional[int] = None
    vwap_window: Optional[int] = None
    std_ddof: int = 0

    def __post_init__(self) -> None:
        _require_positive_int(self.lookback, "lookback")
        _require_non_negative_int(self.std_ddof, "std_ddof")
        _require_ddof_smaller_than_lookback(self.std_ddof, self.lookback)

        if self.ema_spans is not None:
            if not self.ema_spans:
                raise NormalizerInputError("ema_spans must not be empty.")
            for span in self.ema_spans:
                _require_positive_int(span, "ema_span")

        for name in (
            "rsi_period",
            "atr_period",
            "macd_fast_span",
            "macd_slow_span",
            "macd_signal_span",
            "vwap_window",
        ):
            value = getattr(self, name)
            if value is not None:
                _require_positive_int(value, name)

        fast = self.resolved_macd_fast_span
        slow = self.resolved_macd_slow_span
        if fast >= slow:
            raise NormalizerInputError(
                "macd_fast_span must be smaller than macd_slow_span."
            )

    @property
    def resolved_ema_spans(self) -> Tuple[int, ...]:
        return self.ema_spans or (self.lookback,)

    @property
    def resolved_rsi_period(self) -> int:
        return self.rsi_period or self.lookback

    @property
    def resolved_atr_period(self) -> int:
        return self.atr_period or self.lookback

    @property
    def resolved_macd_fast_span(self) -> int:
        return self.macd_fast_span or max(2, self.lookback // 2)

    @property
    def resolved_macd_slow_span(self) -> int:
        return self.macd_slow_span or self.lookback

    @property
    def resolved_macd_signal_span(self) -> int:
        return self.macd_signal_span or max(2, self.lookback // 3)

    @property
    def resolved_vwap_window(self) -> int:
        return self.vwap_window or self.lookback


class DynamicMathNormalizer:
    """Vectorized normalizer for one or more independent timeframes."""

    def __init__(self, config: Optional[NormalizerConfig] = None) -> None:
        self.config = config or NormalizerConfig()

    def extract_frame_features(self, frame: pd.DataFrame) -> pd.DataFrame:
        """Calculate raw feature streams from one OHLCV dataframe."""

        ohlcv = prepare_ohlcv_frame(frame)
        features = pd.DataFrame(index=ohlcv.index, dtype="float64")

        features["VOLUME"] = extract_volume(ohlcv)

        ema_distances = extract_ema_distances(
            ohlcv, spans=self.config.resolved_ema_spans
        )
        features = features.join(ema_distances)

        features["RSI"] = extract_rsi(
            ohlcv, period=self.config.resolved_rsi_period
        )
        features["ATR"] = extract_atr(
            ohlcv, period=self.config.resolved_atr_period
        )
        features["MACD"] = extract_macd_histogram(
            ohlcv,
            fast_span=self.config.resolved_macd_fast_span,
            slow_span=self.config.resolved_macd_slow_span,
            signal_span=self.config.resolved_macd_signal_span,
        )
        features["VWAP"] = extract_vwap_distance(
            ohlcv, window=self.config.resolved_vwap_window
        )

        return features

    def normalize_frame(
        self, frame: pd.DataFrame, timeframe: Optional[str] = None
    ) -> pd.DataFrame:
        """Return rolling Z-scores for one OHLCV dataframe."""

        raw_features = self.extract_frame_features(frame)
        z_scores = rolling_z_score(
            raw_features,
            lookback=self.config.lookback,
            ddof=self.config.std_ddof,
        )

        if timeframe is None:
            return z_scores

        return z_scores.rename(
            columns={column: f"{timeframe}_{column}_z" for column in z_scores.columns}
        )

    def normalize_timeframes(
        self, frames_by_timeframe: Mapping[str, pd.DataFrame]
    ) -> Dict[str, pd.DataFrame]:
        """Return independent normalized feature frames keyed by timeframe."""

        normalized: Dict[str, pd.DataFrame] = {}
        for timeframe, frame in frames_by_timeframe.items():
            normalized[timeframe] = self.normalize_frame(frame, timeframe=timeframe)
        return normalized

    def latest_vector(self, frames_by_timeframe: Mapping[str, pd.DataFrame]) -> pd.Series:
        """Return the latest normalized row across all supplied timeframes."""

        latest_values = {}
        for timeframe, normalized in self.normalize_timeframes(frames_by_timeframe).items():
            if normalized.empty:
                continue
            latest_values.update(normalized.iloc[-1].to_dict())

        return pd.Series(latest_values, dtype="float64")


def rolling_z_score(
    values: FeatureFrame,
    lookback: int = DEFAULT_LOOKBACK,
    ddof: int = 0,
) -> FeatureFrame:
    """Calculate rolling Z-scores with matched mean/std windows.

    Warm-up rows remain NaN until a full lookback window is available. If a
    full window has zero variance, the Z-score is set to 0.0 because the current
    observation is not statistically distant from that constant local regime.
    """

    _require_positive_int(lookback, "lookback")
    _require_non_negative_int(ddof, "ddof")
    _require_ddof_smaller_than_lookback(ddof, lookback)

    numeric = _as_numeric_pandas(values)
    rolling = numeric.rolling(window=lookback, min_periods=lookback)
    rolling_mean = rolling.mean()
    rolling_std = rolling.std(ddof=ddof)

    z_scores = (numeric - rolling_mean) / rolling_std.replace(0.0, np.nan)
    z_scores = z_scores.replace([np.inf, -np.inf], np.nan)

    full_window_counts = numeric.rolling(window=lookback, min_periods=lookback).count()
    zero_variance = rolling_std.eq(0.0) & full_window_counts.eq(lookback)
    z_scores = z_scores.mask(zero_variance, 0.0)

    return z_scores


def normalize_ohlcv_frame(
    frame: pd.DataFrame,
    timeframe: Optional[str] = None,
    config: Optional[NormalizerConfig] = None,
) -> pd.DataFrame:
    """Convenience wrapper for normalizing a single OHLCV dataframe."""

    return DynamicMathNormalizer(config=config).normalize_frame(frame, timeframe=timeframe)


def normalize_ohlcv_timeframes(
    frames_by_timeframe: Mapping[str, pd.DataFrame],
    config: Optional[NormalizerConfig] = None,
) -> Dict[str, pd.DataFrame]:
    """Convenience wrapper for normalizing multiple independent timeframes."""

    return DynamicMathNormalizer(config=config).normalize_timeframes(frames_by_timeframe)


def latest_normalized_vector(
    frames_by_timeframe: Mapping[str, pd.DataFrame],
    config: Optional[NormalizerConfig] = None,
) -> pd.Series:
    """Convenience wrapper returning the latest flat multi-timeframe vector."""

    return DynamicMathNormalizer(config=config).latest_vector(frames_by_timeframe)


def prepare_ohlcv_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Validate and canonicalize OHLCV columns without mutating input."""

    if not isinstance(frame, pd.DataFrame):
        raise NormalizerInputError("frame must be a pandas DataFrame.")
    if frame.empty:
        raise NormalizerInputError("frame must not be empty.")

    lower_to_original = {str(column).lower(): column for column in frame.columns}
    missing = [
        column for column in REQUIRED_OHLCV_COLUMNS if column not in lower_to_original
    ]
    if missing:
        raise NormalizerInputError(
            "frame is missing required OHLCV columns: " + ", ".join(missing)
        )

    rename_map = {
        lower_to_original[column]: column for column in REQUIRED_OHLCV_COLUMNS
    }
    ohlcv = frame.rename(columns=rename_map).loc[:, REQUIRED_OHLCV_COLUMNS].copy()

    for column in REQUIRED_OHLCV_COLUMNS:
        ohlcv[column] = pd.to_numeric(ohlcv[column], errors="coerce")

    return ohlcv


def extract_volume(frame: pd.DataFrame) -> pd.Series:
    """Return raw volume as the VOLUME extractor stream."""

    return prepare_ohlcv_frame(frame)["volume"].astype("float64")


def extract_ema_distances(
    frame: pd.DataFrame,
    spans: Optional[Iterable[int]] = None,
) -> pd.DataFrame:
    """Return close minus EMA distance streams for each configured span."""

    ohlcv = prepare_ohlcv_frame(frame)
    spans_tuple = tuple(spans or (DEFAULT_LOOKBACK,))
    if not spans_tuple:
        raise NormalizerInputError("spans must not be empty.")

    close = ohlcv["close"]
    distances = pd.DataFrame(index=ohlcv.index, dtype="float64")

    for span in spans_tuple:
        _require_positive_int(span, "span")
        ema = close.ewm(span=span, adjust=False, min_periods=1).mean()
        column = "EMA" if len(spans_tuple) == 1 else f"EMA_{span}"
        distances[column] = close - ema

    return distances


def extract_rsi(frame: pd.DataFrame, period: int = DEFAULT_LOOKBACK) -> pd.Series:
    """Return a Wilder-style RSI stream."""

    _require_positive_int(period, "period")
    ohlcv = prepare_ohlcv_frame(frame)

    delta = ohlcv["close"].diff()
    gain = delta.clip(lower=0.0)
    loss = -delta.clip(upper=0.0)

    average_gain = gain.ewm(alpha=1.0 / period, adjust=False, min_periods=period).mean()
    average_loss = loss.ewm(alpha=1.0 / period, adjust=False, min_periods=period).mean()

    relative_strength = average_gain / average_loss.replace(0.0, np.nan)
    rsi = 100.0 - (100.0 / (1.0 + relative_strength))
    rsi = rsi.mask(average_loss.eq(0.0) & average_gain.gt(0.0), 100.0)
    rsi = rsi.mask(average_gain.eq(0.0) & average_loss.gt(0.0), 0.0)
    rsi = rsi.mask(average_gain.eq(0.0) & average_loss.eq(0.0), 50.0)

    return rsi.astype("float64").rename("RSI")


def extract_atr(frame: pd.DataFrame, period: int = DEFAULT_LOOKBACK) -> pd.Series:
    """Return a Wilder-style Average True Range stream."""

    _require_positive_int(period, "period")
    true_range = extract_true_range(frame)
    atr = true_range.ewm(alpha=1.0 / period, adjust=False, min_periods=period).mean()
    return atr.astype("float64").rename("ATR")


def extract_true_range(frame: pd.DataFrame) -> pd.Series:
    """Return the true range stream used by ATR."""

    ohlcv = prepare_ohlcv_frame(frame)
    high = ohlcv["high"]
    low = ohlcv["low"]
    previous_close = ohlcv["close"].shift(1)

    ranges = pd.concat(
        [
            high - low,
            (high - previous_close).abs(),
            (low - previous_close).abs(),
        ],
        axis=1,
    )

    return ranges.max(axis=1).astype("float64").rename("TRUE_RANGE")


def extract_macd_histogram(
    frame: pd.DataFrame,
    fast_span: Optional[int] = None,
    slow_span: Optional[int] = None,
    signal_span: Optional[int] = None,
) -> pd.Series:
    """Return MACD histogram as the MACD extractor stream."""

    fast = fast_span or max(2, DEFAULT_LOOKBACK // 2)
    slow = slow_span or DEFAULT_LOOKBACK
    signal = signal_span or max(2, DEFAULT_LOOKBACK // 3)

    _require_positive_int(fast, "fast_span")
    _require_positive_int(slow, "slow_span")
    _require_positive_int(signal, "signal_span")
    if fast >= slow:
        raise NormalizerInputError("fast_span must be smaller than slow_span.")

    ohlcv = prepare_ohlcv_frame(frame)
    close = ohlcv["close"]
    ema_fast = close.ewm(span=fast, adjust=False, min_periods=1).mean()
    ema_slow = close.ewm(span=slow, adjust=False, min_periods=1).mean()
    macd_line = ema_fast - ema_slow
    signal_line = macd_line.ewm(span=signal, adjust=False, min_periods=1).mean()

    return (macd_line - signal_line).astype("float64").rename("MACD")


def extract_vwap_distance(
    frame: pd.DataFrame, window: int = DEFAULT_LOOKBACK
) -> pd.Series:
    """Return close minus rolling VWAP distance."""

    _require_positive_int(window, "window")
    ohlcv = prepare_ohlcv_frame(frame)

    typical_price = (ohlcv["high"] + ohlcv["low"] + ohlcv["close"]) / 3.0
    price_volume = typical_price * ohlcv["volume"]
    rolling_volume = ohlcv["volume"].rolling(window=window, min_periods=window).sum()
    rolling_price_volume = price_volume.rolling(
        window=window, min_periods=window
    ).sum()
    rolling_vwap = rolling_price_volume / rolling_volume.replace(0.0, np.nan)

    return (ohlcv["close"] - rolling_vwap).astype("float64").rename("VWAP")


def _as_numeric_pandas(values: FeatureFrame) -> FeatureFrame:
    if isinstance(values, pd.Series):
        return pd.to_numeric(values, errors="coerce").astype("float64")
    if isinstance(values, pd.DataFrame):
        return values.apply(pd.to_numeric, errors="coerce").astype("float64")
    raise NormalizerInputError("values must be a pandas Series or DataFrame.")


def _require_positive_int(value: int, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise NormalizerInputError(f"{name} must be a positive integer.")


def _require_non_negative_int(value: int, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise NormalizerInputError(f"{name} must be a non-negative integer.")


def _require_ddof_smaller_than_lookback(ddof: int, lookback: int) -> None:
    if ddof >= lookback:
        raise NormalizerInputError("ddof must be smaller than lookback.")


__all__ = [
    "DEFAULT_LOOKBACK",
    "REQUIRED_OHLCV_COLUMNS",
    "DynamicMathNormalizer",
    "NormalizerConfig",
    "NormalizerInputError",
    "extract_atr",
    "extract_ema_distances",
    "extract_macd_histogram",
    "extract_rsi",
    "extract_true_range",
    "extract_volume",
    "extract_vwap_distance",
    "latest_normalized_vector",
    "normalize_ohlcv_frame",
    "normalize_ohlcv_timeframes",
    "prepare_ohlcv_frame",
    "rolling_z_score",
]
