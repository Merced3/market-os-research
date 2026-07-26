"""Streaming statistical transformers for Market OS Information Bars.

This module owns `README.md` Task 2 of the Information-Space migration: converting
completed, nominal Information Bars into unitless multi-scale Z-score packets. It 
is asset-blind, provider-neutral, and does not choose lookback windows or
thresholds internally.
"""

from __future__ import annotations

import inspect
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Sequence, Union

from data_processors import RollingWelford
from data_stream import DataStreamError


ZScorePacket = Dict[str, Any]
TransformerSink = Union[
    List[ZScorePacket],
    Callable[[ZScorePacket], Union[Awaitable[None], None]],
]


class RollingStatisticalTransformer:
    """Multi-scale rolling Z-score transformer for completed Information Bars."""

    def __init__(
        self,
        sink: TransformerSink,
        lookback_scales: Sequence[int],
    ) -> None:
        if not isinstance(sink, list) and not callable(sink):
            raise DataStreamError("sink must be a list or callable packet consumer.")

        self.sink = sink
        self.lookback_scales = self._validate_lookback_scales(lookback_scales)
        self._trackers: Dict[int, Dict[str, RollingWelford]] = {
            scale: {
                "price": RollingWelford(scale),
                "delta": RollingWelford(scale),
                "ticks": RollingWelford(scale),
            }
            for scale in self.lookback_scales
        }

    async def process_bar(self, bar: dict) -> None:
        """Transform one completed Information Bar and dispatch Z-score packet."""
        self._validate_bar(bar)

        price_velocity = float(bar["close"]) - float(bar["open"])
        imbalance = float(bar["cumulative_delta"])
        activity_density = float(bar["tick_count"])
        raw_values = {
            "price": price_velocity,
            "delta": imbalance,
            "ticks": activity_density,
        }

        packet: ZScorePacket = {
            "bar_id": bar["bar_id"],
            "source_processor": bar["source_processor"],
        }

        # Step 1: Evaluate metrics against the active window FIRST
        for scale in self.lookback_scales:
            scale_trackers = self._trackers[scale]
            packet[f"Z_price_v{scale}"] = self._z_score(
                raw_values["price"],
                scale_trackers["price"],
                scale,
            )
            packet[f"Z_delta_v{scale}"] = self._z_score(
                raw_values["delta"],
                scale_trackers["delta"],
                scale,
            )
            packet[f"Z_ticks_v{scale}"] = self._z_score(
                raw_values["ticks"],
                scale_trackers["ticks"],
                scale,
            )

        # Step 2: Advance the rolling statistical history SECOND
        for scale in self.lookback_scales:
            scale_trackers = self._trackers[scale]
            scale_trackers["price"].update(raw_values["price"])
            scale_trackers["delta"].update(raw_values["delta"])
            scale_trackers["ticks"].update(raw_values["ticks"])

        await self._emit(packet)

    @property
    def is_ready(self) -> bool:
        """Return whether every multi-scale statistical tracker is saturated."""

        return all(
            tracker.is_ready
            for scale_trackers in self._trackers.values()
            for tracker in scale_trackers.values()
        )

    @staticmethod
    def _validate_lookback_scales(lookback_scales: Sequence[int]) -> tuple[int, ...]:
        if isinstance(lookback_scales, (str, bytes)):
            raise ValueError("lookback_scales must be a sequence of positive integers.")

        scales = tuple(lookback_scales)
        if not scales:
            raise ValueError("lookback_scales must not be empty.")

        for scale in scales:
            if isinstance(scale, bool) or not isinstance(scale, int) or scale <= 0:
                raise ValueError(
                    "lookback_scales must contain only positive integers."
                )

        if len(set(scales)) != len(scales):
            raise ValueError("lookback_scales must not contain duplicate values.")

        return scales

    @staticmethod
    def _validate_bar(bar: Mapping[str, Any]) -> None:
        required_keys = {
            "bar_id",
            "source_processor",
            "open",
            "close",
            "cumulative_delta",
            "tick_count",
        }
        missing = required_keys.difference(bar.keys())
        if missing:
            raise DataStreamError(
                "information bar is missing required keys: "
                + ", ".join(sorted(missing))
            )

    @staticmethod
    def _z_score(value: float, tracker: RollingWelford, scale: int) -> float:
        if tracker.count < scale:
            return 0.0

        std_dev = tracker.std_dev
        if std_dev <= 0.0:
            return 0.0

        return (value - tracker.mean) / std_dev

    async def _emit(self, packet: ZScorePacket) -> None:
        if isinstance(self.sink, list):
            self.sink.append(packet)
            return

        result = self.sink(packet)
        if inspect.isawaitable(result):
            await result


__all__ = [
    "RollingStatisticalTransformer",
    "TransformerSink",
    "ZScorePacket",
]
