"""Streaming binary state-space construction for Market OS research.

The active matrix node consumes unitless Z-score packets from
`data_transformers.py` and emits flat binary dictionaries. It does not know
about assets, vendors, timeframes, pandas dataframes, or technical indicators.
"""

from __future__ import annotations

from dataclasses import dataclass
import inspect
from math import isfinite
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Union

from core_shared.config import Z_SCORE_BUCKETS as CONFIG_Z_SCORE_BUCKETS
from data_stream import DataStreamError


BinaryMatrixRow = Dict[str, Any]
MatrixSink = Union[
    List[BinaryMatrixRow],
    Callable[[BinaryMatrixRow], Union[Awaitable[None], None]],
]

# WARNING: If downstream architectural changes require passing new non-numeric 
# string tags (e.g., 'market_regime', 'session_name') from the transformer, 
# they MUST be added to this frozenset. If omitted, the _coerce_z_score 
# method will attempt to convert the string to a float and crash the pipeline.
METADATA_KEYS = frozenset(("bar_id", "source_processor"))


class MatrixBuilderInputError(ValueError):
    """Raised when a Z-score packet cannot be discretized safely."""


@dataclass(frozen=True)
class ZScoreBucket:
    """One binary gate over a continuous Z-score distribution."""

    name: str
    lower: Optional[float] = None
    upper: Optional[float] = None
    include_lower: bool = False
    include_upper: bool = False

    def contains(self, value: float) -> bool:
        if not isfinite(value):
            return False

        if self.lower is not None:
            if self.include_lower:
                if value < self.lower:
                    return False
            elif value <= self.lower:
                return False

        if self.upper is not None:
            if self.include_upper:
                if value > self.upper:
                    return False
            elif value >= self.upper:
                return False

        return True


Z_SCORE_BUCKET_DEFINITIONS = {
    "lt_neg2": ZScoreBucket("lt_neg2", upper=-2.0, include_upper=True),
    "lt_neg1": ZScoreBucket(
        "lt_neg1",
        lower=-2.0,
        upper=-1.0,
        include_upper=True,
    ),
    "baseline": ZScoreBucket("baseline", lower=-1.0, upper=1.0),
    "gt_1": ZScoreBucket("gt_1", lower=1.0, upper=2.0, include_lower=True),
    "gt_2": ZScoreBucket("gt_2", lower=2.0, upper=3.0, include_lower=True),
    "gt_3": ZScoreBucket("gt_3", lower=3.0, include_lower=True),
}

Z_SCORE_BUCKETS = tuple(
    Z_SCORE_BUCKET_DEFINITIONS[name] for name in CONFIG_Z_SCORE_BUCKETS
)


class MatrixBuilder:
    """Convert streaming Z-score packets into flat binary matrix rows."""

    def __init__(self, sink: MatrixSink) -> None:
        if not isinstance(sink, list) and not callable(sink):
            raise DataStreamError("sink must be a list or callable row consumer.")

        self.sink = sink
        self.buckets = Z_SCORE_BUCKETS

    async def process_packet(self, packet: dict) -> None:
        """Discretize one unitless Z-score packet and dispatch a binary row."""
        self._validate_packet(packet)

        row: BinaryMatrixRow = {}
        for key, value in packet.items():
            if key in METADATA_KEYS:
                row[key] = value
                continue

            if not str(key).startswith("Z_"):
                raise MatrixBuilderInputError(
                    f"packet key {key!r} is neither metadata nor a Z-score key."
                )

            z_value = self._coerce_z_score(key, value)
            for bucket in self.buckets:
                row[f"{key}_{bucket.name}"] = 1 if bucket.contains(z_value) else 0

        await self._emit(row)

    @staticmethod
    def _validate_packet(packet: Mapping[str, Any]) -> None:
        if not isinstance(packet, Mapping):
            raise MatrixBuilderInputError("packet must be a mapping.")

        missing = METADATA_KEYS.difference(packet.keys())
        if missing:
            raise MatrixBuilderInputError(
                "packet is missing required metadata keys: "
                + ", ".join(sorted(missing))
            )

    @staticmethod
    def _coerce_z_score(key: str, value: Any) -> float:
        try:
            return float(value)
        except (TypeError, ValueError) as exc:
            raise MatrixBuilderInputError(
                f"Z-score key {key!r} must contain a numeric value."
            ) from exc

    async def _emit(self, row: BinaryMatrixRow) -> None:
        if isinstance(self.sink, list):
            self.sink.append(row)
            return

        result = self.sink(row)
        if inspect.isawaitable(result):
            await result


def expected_binary_feature_count(z_score_key_count: int) -> int:
    """Return the number of binary columns emitted for N Z-score inputs."""

    if not isinstance(z_score_key_count, int) or z_score_key_count < 0:
        raise MatrixBuilderInputError("z_score_key_count must be a non-negative int.")
    return z_score_key_count * len(Z_SCORE_BUCKETS)


__all__ = [
    "BinaryMatrixRow",
    "METADATA_KEYS",
    "MatrixBuilder",
    "MatrixBuilderInputError",
    "MatrixSink",
    "Z_SCORE_BUCKETS",
    "ZScoreBucket",
    "expected_binary_feature_count",
]
