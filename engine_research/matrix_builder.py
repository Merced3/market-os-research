"""Streaming binary state-space construction for Market OS research.

The active matrix node consumes unitless Z-score packets from
`data_transformers.py` and emits flat binary dictionaries. It does not know
about assets, vendors, timeframes, pandas dataframes, or technical indicators.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterator, Sequence as SequenceCollection
from copy import deepcopy
from dataclasses import dataclass
import inspect
from math import isfinite
from threading import RLock
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Union,
    overload,
)

from core_shared.config import Z_SCORE_BUCKETS as CONFIG_Z_SCORE_BUCKETS
from data_stream import DataStreamError


BinaryMatrixRow = Dict[str, Any]
MatrixSink = Callable[[BinaryMatrixRow], Union[Awaitable[None], None]]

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


class MatrixBuilder(SequenceCollection[BinaryMatrixRow]):
    """Convert Z-score packets into a fixed-capacity binary row sequence."""

    def __init__(
        self,
        sink: Optional[MatrixSink] = None,
        max_rows: int = 10_000,
    ) -> None:
        if sink is not None and not callable(sink):
            raise DataStreamError("sink must be a callable row consumer or None.")
        if (
            not isinstance(max_rows, int)
            or isinstance(max_rows, bool)
            or max_rows <= 0
        ):
            raise MatrixBuilderInputError("max_rows must be a positive integer.")

        self.sink = sink
        self.max_rows = max_rows
        self._rows: deque[BinaryMatrixRow] = deque(maxlen=max_rows)
        self._rows_lock = RLock()
        self.buckets = Z_SCORE_BUCKETS

    def __len__(self) -> int:
        """Return the number of retained rows, bounded by ``max_rows``."""

        with self._rows_lock:
            return len(self._rows)

    def __iter__(self) -> Iterator[BinaryMatrixRow]:
        """Iterate over stable row copies from oldest to newest."""

        return iter(self.snapshot())

    @overload
    def __getitem__(self, index: int) -> BinaryMatrixRow:
        ...

    @overload
    def __getitem__(self, index: slice) -> List[BinaryMatrixRow]:
        ...

    def __getitem__(
        self,
        index: Union[int, slice],
    ) -> Union[BinaryMatrixRow, List[BinaryMatrixRow]]:
        """Return one row copy or a list snapshot for a bounded slice."""

        with self._rows_lock:
            if isinstance(index, slice):
                return deepcopy(list(self._rows)[index])
            return deepcopy(self._rows[index])

    def snapshot(self) -> List[BinaryMatrixRow]:
        """Return a thread-safe deep copy of the retained matrix window."""

        with self._rows_lock:
            return deepcopy(list(self._rows))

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

        with self._rows_lock:
            self._rows.append(deepcopy(row))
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
        if self.sink is None:
            return

        result = self.sink(dict(row))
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
