"""Shared persistence repositories for validated Market OS alpha manifests.

The research pipeline depends only on :class:`AlphaManifestRepository`. Concrete
storage adapters own connection details and schema mechanics, allowing SQLite to
be replaced by a remote database without changing pattern discovery or
walk-forward validation code.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime, timezone
import math
from pathlib import Path
import sqlite3
from threading import RLock
from typing import List, Optional, Tuple, Type

import pandas as pd


MANIFEST_COLUMNS = (
    "serial_number",
    "depth",
    "oos_win_rate",
    "oos_net_edge",
    "oos_standard_error",
)


class ManifestPersistenceError(ValueError):
    """Raised when a manifest cannot be represented by the repository schema."""


class AlphaManifestRepository(ABC):
    """Storage interface for active out-of-sample alpha manifests."""

    @abstractmethod
    def _initialize_schema(self) -> None:
        """Create the repository's required storage structures."""

    @abstractmethod
    def upsert_manifest(self, asset: str, manifest_df: pd.DataFrame) -> None:
        """Insert or refresh every active pattern in an asset manifest."""

    @abstractmethod
    def get_active_patterns(self, asset: str) -> List[dict]:
        """Return the currently active patterns for one asset."""


class SQLiteManifestAdapter(AlphaManifestRepository):
    """SQLite-backed alpha manifest repository with atomic batch upserts."""

    def __init__(self, db_path: str = "market_os_manifest.db") -> None:
        if not isinstance(db_path, str) or not db_path.strip():
            raise ManifestPersistenceError("db_path must be a non-empty string.")

        self.db_path = db_path
        self._lock = RLock()
        self._closed = False
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(db_path, check_same_thread=False)
        self._connection.row_factory = sqlite3.Row

        try:
            self._initialize_schema()
        except Exception:
            self._connection.close()
            self._closed = True
            raise

    def _initialize_schema(self) -> None:
        """Create the active manifest table and its asset-pattern identity key."""

        with self._lock:
            self._ensure_open()
            with self._connection:
                self._connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS active_manifests (
                        asset TEXT NOT NULL,
                        serial_number TEXT NOT NULL,
                        depth INTEGER NOT NULL,
                        oos_win_rate REAL NOT NULL,
                        oos_net_edge REAL NOT NULL,
                        oos_standard_error REAL NOT NULL,
                        discovered_at TIMESTAMP NOT NULL,
                        is_active BOOLEAN NOT NULL DEFAULT 1,
                        UNIQUE (asset, serial_number)
                    )
                    """
                )

    def upsert_manifest(self, asset: str, manifest_df: pd.DataFrame) -> None:
        """Persist an OOS manifest and reactivate any rediscovered serial numbers."""

        normalized_asset = _require_text(asset, "asset")
        records = _manifest_records(normalized_asset, manifest_df)
        if not records:
            return

        with self._lock:
            self._ensure_open()
            with self._connection:
                self._connection.executemany(
                    """
                    INSERT INTO active_manifests (
                        asset,
                        serial_number,
                        depth,
                        oos_win_rate,
                        oos_net_edge,
                        oos_standard_error,
                        discovered_at,
                        is_active
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, 1)
                    ON CONFLICT(asset, serial_number) DO UPDATE SET
                        depth = excluded.depth,
                        oos_win_rate = excluded.oos_win_rate,
                        oos_net_edge = excluded.oos_net_edge,
                        oos_standard_error = excluded.oos_standard_error,
                        is_active = 1
                    """,
                    records,
                )

    def get_active_patterns(self, asset: str) -> List[dict]:
        """Return active patterns ordered by OOS edge and serial number."""

        normalized_asset = _require_text(asset, "asset")
        with self._lock:
            self._ensure_open()
            rows = self._connection.execute(
                """
                SELECT
                    asset,
                    serial_number,
                    depth,
                    oos_win_rate,
                    oos_net_edge,
                    oos_standard_error,
                    discovered_at,
                    is_active
                FROM active_manifests
                WHERE asset = ? AND is_active = 1
                ORDER BY oos_net_edge DESC, serial_number ASC
                """,
                (normalized_asset,),
            ).fetchall()

        patterns = [dict(row) for row in rows]
        for pattern in patterns:
            pattern["is_active"] = bool(pattern["is_active"])
        return patterns

    def close(self) -> None:
        """Release the adapter's persistent SQLite connection."""

        with self._lock:
            if self._closed:
                return
            self._connection.close()
            self._closed = True

    def __enter__(self) -> "SQLiteManifestAdapter":
        self._ensure_open()
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: object,
    ) -> None:
        self.close()

    def _ensure_open(self) -> None:
        if self._closed:
            raise ManifestPersistenceError("SQLite manifest repository is closed.")


def _manifest_records(asset: str, manifest_df: pd.DataFrame) -> List[Tuple[object, ...]]:
    if not isinstance(manifest_df, pd.DataFrame):
        raise ManifestPersistenceError("manifest_df must be a pandas DataFrame.")

    missing_columns = set(MANIFEST_COLUMNS).difference(manifest_df.columns)
    if missing_columns:
        missing = ", ".join(sorted(missing_columns))
        raise ManifestPersistenceError(
            f"manifest_df is missing required columns: {missing}"
        )
    if manifest_df.empty:
        return []

    discovered_at = datetime.now(timezone.utc).isoformat()
    records: List[Tuple[object, ...]] = []
    for row in manifest_df.loc[:, MANIFEST_COLUMNS].itertuples(
        index=False,
        name=None,
    ):
        serial_number = _require_text(row[0], "serial_number")
        depth = _require_depth(row[1])
        win_rate = _require_finite_float(row[2], "oos_win_rate")
        net_edge = _require_finite_float(row[3], "oos_net_edge")
        standard_error = _require_finite_float(row[4], "oos_standard_error")
        records.append(
            (
                asset,
                serial_number,
                depth,
                win_rate,
                net_edge,
                standard_error,
                discovered_at,
            )
        )
    return records


def _require_text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ManifestPersistenceError(f"{name} must be a non-empty string.")
    return value.strip()


def _require_depth(value: object) -> int:
    depth_as_float = _require_finite_float(value, "depth")
    if not depth_as_float.is_integer() or depth_as_float <= 0.0:
        raise ManifestPersistenceError("depth must be a positive integer.")
    return int(depth_as_float)


def _require_finite_float(value: object, name: str) -> float:
    if isinstance(value, bool):
        raise ManifestPersistenceError(f"{name} must be a finite number.")
    try:
        number = float(value)
    except (TypeError, ValueError) as error:
        raise ManifestPersistenceError(
            f"{name} must be a finite number."
        ) from error
    if not math.isfinite(number):
        raise ManifestPersistenceError(f"{name} must be a finite number.")
    return number


__all__ = [
    "AlphaManifestRepository",
    "MANIFEST_COLUMNS",
    "ManifestPersistenceError",
    "SQLiteManifestAdapter",
]
