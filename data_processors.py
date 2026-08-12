"""Stateful Information-Space bar processing for Market OS.

Future Architecture Notes:
    1. Strategy Pattern Migration: When multi-pipeline (A/B) shadow testing is 
       introduced, refactor VolumeProcessor to use an injected composition 
       model rather than distinct class definitions. A single container will 
       manage async loops, schemas, and state ledger buckets, delegating the 
       boundary math via `.is_complete(state)` and `.on_bar_complete(bar)` 
       methods to dedicated strategy calculators (e.g., AbsoluteVolumeStrategy, 
       DynamicVolumeStrategy, EntropyStrategy).
    2. Deferred Sprints: DeltaThreshold/Run and InformationEntropy processors 
       remain intentionally deferred to future sprints. Keeping those paths 
       out of the active runtime prevents technical drift, ghost code, and 
       accidental reintroduction of provider-style boundary constraints while 
       the volume-bar stream is being stabilized.

The active processor consumes already-standardized `{p, s, t}` trade ticks and
lets the stream's own rolling volume profile define Information-Space bar
boundaries.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import inspect
from math import isfinite, log2
from time import monotonic
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Union

from core_shared.system_logger import get_system_logger
from data_stream import DataStreamError


logger = get_system_logger(__name__)


Tick = Mapping[str, Any]
TickBatch = Sequence[Tick]
InformationBar = Dict[str, Any]

BarSink = Union[
    List[InformationBar],
    Callable[[InformationBar], Union[Awaitable[None], None]],
]


class BarDeliveryError(DataStreamError):
    """Raised when a completed bar cannot be delivered safely downstream."""


@dataclass
class InformationBarState:
    """Mutable per-processor bucket state preserved across tick batches."""

    source_processor: str
    bar_id: int = 0
    open_price: Optional[float] = None
    high_price: Optional[float] = None
    low_price: Optional[float] = None
    close_price: Optional[float] = None
    volume: float = 0.0
    dollar_value: float = 0.0
    cumulative_delta: float = 0.0
    tick_count: int = 0
    previous_price: Optional[float] = None
    previous_direction: int = 0
    size_counts: Dict[float, int] = field(default_factory=dict)
    direction_counts: Dict[int, int] = field(default_factory=dict)

    def observe(self, tick: Tick) -> None:
        price = _tick_price(tick)
        size = _tick_size(tick)
        direction = _tick_direction(
            price=price,
            previous_price=self.previous_price,
            previous_direction=self.previous_direction,
        )

        if self.open_price is None:
            self.open_price = price
            self.high_price = price
            self.low_price = price
        else:
            self.high_price = max(float(self.high_price), price)
            self.low_price = min(float(self.low_price), price)

        self.close_price = price
        self.volume += size
        self.dollar_value += price * size
        self.cumulative_delta += direction * size
        self.tick_count += 1

        self.size_counts[size] = self.size_counts.get(size, 0) + 1
        self.direction_counts[direction] = self.direction_counts.get(direction, 0) + 1

        self.previous_price = price
        self.previous_direction = direction

    def build_context(self, tick: Tick) -> Dict[str, Any]:
        size_entropy = _shannon_entropy(self.size_counts)
        direction_entropy = _shannon_entropy(self.direction_counts)
        return {
            "source_processor": self.source_processor,
            "bar_id": self.bar_id,
            "open": self.open_price,
            "high": self.high_price,
            "low": self.low_price,
            "close": self.close_price,
            "volume": self.volume,
            "dollar_value": self.dollar_value,
            "cumulative_delta": self.cumulative_delta,
            "abs_cumulative_delta": abs(self.cumulative_delta),
            "tick_count": self.tick_count,
            "last_tick": dict(tick),
            "previous_price": self.previous_price,
            "previous_direction": self.previous_direction,
            "size_entropy": size_entropy,
            "transaction_size_entropy": size_entropy,
            "direction_entropy": direction_entropy,
            "size_counts": dict(self.size_counts),
            "direction_counts": dict(self.direction_counts),
        }

    def emit_bar(self) -> InformationBar:
        bar = self._build_completed_bar()
        self._commit_completed_bar()
        return bar

    def _build_completed_bar(self) -> InformationBar:
        """Build the current completed bar without advancing mutable state."""

        if self.open_price is None:
            raise DataStreamError("cannot emit an empty Information-Space bar.")

        return {
            "bar_id": self.bar_id,
            "open": float(self.open_price),
            "high": float(self.high_price),
            "low": float(self.low_price),
            "close": float(self.close_price),
            "volume": float(self.volume),
            "cumulative_delta": float(self.cumulative_delta),
            "tick_count": int(self.tick_count),
            "source_processor": self.source_processor,
        }

    def _commit_completed_bar(self) -> None:
        """Advance state exactly once after successful downstream delivery."""

        if self.open_price is None:
            raise DataStreamError("cannot commit an empty Information-Space bar.")
        self.bar_id += 1
        self.reset_current_bucket()

    def reset_current_bucket(self) -> None:
        self.open_price = None
        self.high_price = None
        self.low_price = None
        self.close_price = None
        self.volume = 0.0
        self.dollar_value = 0.0
        self.cumulative_delta = 0.0
        self.tick_count = 0
        self.size_counts.clear()
        self.direction_counts.clear()


def _validate_tick(tick: Tick) -> None:
    missing = {"p", "s", "t"}.difference(tick.keys())
    if missing:
        raise DataStreamError(
            "processor tick is missing required keys: "
            + ", ".join(sorted(missing))
        )
    _tick_price(tick)
    _tick_size(tick)
    int(tick["t"])


def _tick_price(tick: Tick) -> float:
    price = float(tick["p"])
    if not isfinite(price):
        raise DataStreamError("tick price must be finite.")
    return price


def _tick_size(tick: Tick) -> float:
    size = float(tick["s"])
    if not isfinite(size) or size < 0.0:
        raise DataStreamError("tick size must be finite and non-negative.")
    return size


def _tick_direction(
    price: float,
    previous_price: Optional[float],
    previous_direction: int,
) -> int:
    if previous_price is None:
        return previous_direction
    if price > previous_price:
        return 1
    if price < previous_price:
        return -1
    return previous_direction


def _shannon_entropy(counts: Mapping[Any, int]) -> float:
    total = float(sum(counts.values()))
    if total <= 0.0:
        return 0.0

    entropy = 0.0
    for count in counts.values():
        probability = float(count) / total
        if probability > 0.0:
            entropy -= probability * log2(probability)
    return entropy


class RollingWelford:
    """Fixed-window rolling mean and variance calculator for streaming bars."""

    def __init__(self, N: int) -> None:
        if not isinstance(N, int) or N <= 0:
            raise ValueError("N must be a positive integer.")

        self.N = N
        self._values: deque[float] = deque(maxlen=N)
        self._mean = 0.0
        self.M = 0.0

    def update(self, value: float) -> None:
        """Ingest one value and keep statistics bounded to the last N samples."""
        numeric_value = float(value)

        if len(self._values) == self.N:
            expired_value = self._values.popleft()
            self._remove(expired_value)

        self._values.append(numeric_value)
        self._add(numeric_value)

    @property
    def mean(self) -> float:
        return self._mean if self._values else 0.0

    @property
    def count(self) -> int:
        return len(self._values)

    @property
    def is_ready(self) -> bool:
        """Return whether the complete rolling reference frame is populated."""

        return self.count >= self.N

    @property
    def variance(self) -> float:
        if not self._values or self.M <= 0.0:
            return 0.0
        return self.M / len(self._values)

    @property
    def std_dev(self) -> float:
        variance = self.variance
        if variance <= 0.0:
            return 0.0
        return variance ** 0.5

    def _add(self, value: float) -> None:
        count = len(self._values)
        if count == 1:
            self._mean = value
            self.M = 0.0
            return

        previous_mean = self._mean
        delta = value - previous_mean
        self._mean = previous_mean + (delta / count)
        delta_after_mean_update = value - self._mean
        self.M += delta * delta_after_mean_update
        self._clamp_variance_floor()

    def _remove(self, value: float) -> None:
        old_count = len(self._values) + 1
        new_count = old_count - 1

        if new_count <= 0:
            self._mean = 0.0
            self.M = 0.0
            return

        previous_mean = self._mean
        new_mean = ((old_count * previous_mean) - value) / new_count
        self.M -= (value - previous_mean) * (value - new_mean)
        self._mean = new_mean
        self._clamp_variance_floor()

    def _clamp_variance_floor(self) -> None:
        if self.M < 0.0:
            self.M = 0.0


class DynamicVolumeProcessor:
    """Autonomous volume-bar processor driven by rolling stream statistics."""

    SOURCE_PROCESSOR = "dynamic_volume"
    ADAPTIVE_VOLUME_FRACTION = 0.0005

    def __init__(
        self,
        sink: BarSink,
        lookback_window: int,
        initial_volume_floor: float,
    ) -> None:
        if not isinstance(lookback_window, int) or lookback_window <= 0:
            raise ValueError("lookback_window must be a positive integer.")
        if float(initial_volume_floor) <= 0.0:
            raise ValueError("initial_volume_floor must be positive.")
        if not isinstance(sink, list) and not callable(sink):
            raise DataStreamError("sink must be a list or callable bar consumer.")

        self.sink = sink
        self.lookback_window = lookback_window
        self.initial_volume_floor = float(initial_volume_floor)
        self.state = InformationBarState(self.SOURCE_PROCESSOR)
        self.rolling_volume = RollingWelford(lookback_window)
        self.dropped_ticks_count = 0
        self._last_processed_time = monotonic()
        self._delivery_failure: Optional[Exception] = None

    async def process_tick(self, tick: Tick) -> None:
        """Process one standardized tick and emit a bar when volume completes."""

        if self._delivery_failure is not None:
            raise BarDeliveryError(
                "processor is halted after a downstream bar delivery failure; "
                "restart and rehydrate before processing more ticks."
            ) from self._delivery_failure

        try:
            _validate_tick(tick)
            self.state.observe(tick)
        except Exception as exc:
            self.dropped_ticks_count += 1
            logger.warning(
                f"Dropped invalid tick: {exc}; raw_tick={tick!r}"
            )
            return

        if self.state.volume >= self._completion_threshold:
            completed_bar = self.state._build_completed_bar()
            completed_volume = float(completed_bar["volume"])
            try:
                await self._emit(completed_bar)
            except Exception as exc:
                self._delivery_failure = exc
                logger.exception(
                    "Fatal downstream bar delivery failure; processor halted "
                    "with completed bucket uncommitted | bar_id=%s",
                    completed_bar["bar_id"],
                )
                raise BarDeliveryError(
                    "downstream bar delivery failed; processor state was not "
                    "advanced and restart/rehydration is required."
                ) from exc

            self.state._commit_completed_bar()
            self.rolling_volume.update(completed_volume)

        self._last_processed_time = monotonic()

    @property
    def last_processed_time(self) -> float:
        """Return the monotonic timestamp of the last successfully processed tick."""

        return self._last_processed_time

    @property
    def is_ready(self) -> bool:
        """Return whether the processor's rolling volume baseline is saturated."""

        return self.rolling_volume.is_ready

    @property
    def active_completion_threshold(self) -> float:
        """Expose the current bar threshold for read-only diagnostics.

        This property reports the implemented threshold formula without
        selecting, validating, or changing the Information-Bar research rule.
        """

        return self._completion_threshold

    @property
    def _completion_threshold(self) -> float:
        if self.rolling_volume.count < self.lookback_window:
            return self.initial_volume_floor
        return self.rolling_volume.mean * self.ADAPTIVE_VOLUME_FRACTION

    async def _emit(self, bar: InformationBar) -> None:
        if isinstance(self.sink, list):
            self.sink.append(bar)
            return

        result = self.sink(bar)
        if inspect.isawaitable(result):
            await result


__all__ = [
    "BarDeliveryError",
    "BarSink",
    "DynamicVolumeProcessor",
    "InformationBar",
    "InformationBarState",
    "RollingWelford",
    "Tick",
    "TickBatch",
]
