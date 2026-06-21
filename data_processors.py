"""Decoupled tick data processor entrypoints for Market OS.

These placeholders consume already-standardized `{p, s, t}` trade ticks. They
are intentionally isolated from the provider ingestion layer so future
aggregation math cannot block live socket IO.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence


Tick = Mapping[str, Any]
TickBatch = Sequence[Tick]


async def cumulative_bucketing_processor(ticks: TickBatch) -> None:
    """Future cumulative volume/dollar-bar aggregation entrypoint."""

    return None


async def delta_threshold_processor(ticks: TickBatch) -> None:
    """Future directional delta and threshold-state entrypoint."""

    return None


async def information_entropy_processor(ticks: TickBatch) -> None:
    """Future information-entropy distribution entrypoint."""

    return None


__all__ = [
    "Tick",
    "TickBatch",
    "cumulative_bucketing_processor",
    "delta_threshold_processor",
    "information_entropy_processor",
]
