"""Read-only observer for Market OS exploratory candidate manifests.

This utility is intentionally isolated from the ingestion and research
pipelines. It periodically opens the configured legacy SQLite manifest database
in strict read-only mode, ranks candidate rows by descriptive legacy metrics,
and renders them without sharing runtime state with the engine. Database names
containing ``alpha`` are retained for schema compatibility and do not mean the
rows are research-validated.

Usage:

    python tools/observer.py
    python tools/observer.py --db-path data/live_alpha.db
    python tools/observer.py --db-path data/sim_alpha.db --refresh-rate 2
"""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime
import math
from pathlib import Path
import sqlite3
import time
from typing import Any, Optional, Sequence

from rich import box
from rich.align import Align
from rich.console import Console, Group, RenderableType
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text


DEFAULT_DB_PATH = "data/live_alpha.db"
DEFAULT_REFRESH_RATE_SECONDS = 5.0
DEFAULT_RESULT_LIMIT = 20


class ObserverDatabaseUnavailable(RuntimeError):
    """Raised when the manifest database is not ready for read-only access."""


def query_active_manifests(
    db_path: str,
    limit: int = DEFAULT_RESULT_LIMIT,
) -> list[dict[str, Any]]:
    """Return active manifests through a strictly read-only SQLite connection."""

    database_path = _resolve_database_path(db_path)
    if not database_path.is_file():
        raise ObserverDatabaseUnavailable(
            f"Database does not exist yet: {database_path}"
        )
    if (
        not isinstance(limit, int)
        or isinstance(limit, bool)
        or limit <= 0
    ):
        raise ValueError("limit must be a positive integer.")

    database_uri = f"{database_path.as_uri()}?mode=ro"
    try:
        connection = sqlite3.connect(
            database_uri,
            uri=True,
            timeout=1.0,
        )
    except sqlite3.OperationalError as exc:
        raise ObserverDatabaseUnavailable(
            f"Database is not ready for read-only access: {database_path}"
        ) from exc

    with closing(connection):
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only = ON")
        try:
            rows = connection.execute(
                """
                SELECT
                    asset,
                    serial_number,
                    oos_win_rate,
                    oos_net_edge,
                    oos_standard_error,
                    discovered_at
                FROM active_manifests
                WHERE is_active = 1
                ORDER BY
                    oos_standard_error ASC,
                    oos_net_edge DESC,
                    serial_number ASC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc).lower():
                raise ObserverDatabaseUnavailable(
                    "Waiting for the active_manifests schema."
                ) from exc
            raise

    return [dict(row) for row in rows]


def build_manifest_table(
    rows: Sequence[dict[str, Any]],
    db_path: str,
) -> Table:
    """Build the current ranked manifest table."""

    table = Table(
        title="Market OS Active Exploratory Candidates",
        caption=(
            f"Read-only source: {_display_path(db_path)} | "
            f"Last refresh: {_current_local_time()}"
        ),
        box=box.SIMPLE_HEAVY,
        expand=True,
        header_style="bold cyan",
        border_style="bright_black",
    )
    table.add_column("#", justify="right", width=3, no_wrap=True)
    table.add_column("Asset", width=8, no_wrap=True)
    table.add_column("Serial Number", ratio=3, overflow="fold")
    table.add_column("Label Hit Rate", justify="right", width=14, no_wrap=True)
    table.add_column("Mean Outcome", justify="right", width=12, no_wrap=True)
    table.add_column("Descriptive SE", justify="right", width=15, no_wrap=True)
    table.add_column("Discovered At", width=25, overflow="ellipsis")

    for rank, row in enumerate(rows, start=1):
        net_edge = float(row["oos_net_edge"])
        edge_style = "green" if net_edge > 0.0 else "red" if net_edge < 0.0 else ""
        table.add_row(
            str(rank),
            Text(str(row["asset"])),
            Text(str(row["serial_number"])),
            f"{float(row['oos_win_rate']):.2%}",
            Text(f"{net_edge:+.6f}", style=edge_style),
            f"{float(row['oos_standard_error']):.6f}",
            Text(str(row["discovered_at"])),
        )

    return table


def run_observer(
    db_path: str,
    refresh_rate: float = DEFAULT_REFRESH_RATE_SECONDS,
) -> None:
    """Continuously refresh the read-only manifest dashboard."""

    validated_refresh_rate = _validate_refresh_rate(refresh_rate)
    console = Console()
    initial_renderable = _build_status_panel(
        "Waiting for the manifest database.",
        db_path,
        style="yellow",
    )

    with Live(
        initial_renderable,
        console=console,
        refresh_per_second=4,
        transient=False,
    ) as live:
        while True:
            try:
                rows = query_active_manifests(db_path)
                if rows:
                    renderable: RenderableType = build_manifest_table(
                        rows,
                        db_path,
                    )
                else:
                    renderable = _build_status_panel(
                        "The database is ready, but no active patterns exist.",
                        db_path,
                        style="cyan",
                    )
            except ObserverDatabaseUnavailable as exc:
                renderable = _build_status_panel(
                    str(exc),
                    db_path,
                    style="yellow",
                )
            except sqlite3.DatabaseError as exc:
                renderable = _build_status_panel(
                    f"Read-only database query failed: {exc}",
                    db_path,
                    style="red",
                )

            live.update(renderable, refresh=True)
            time.sleep(validated_refresh_rate)


def build_parser() -> argparse.ArgumentParser:
    """Build the observer command-line interface."""

    parser = argparse.ArgumentParser(
        description=(
            "Monitor exploratory Market OS candidate manifests in read-only mode."
        )
    )
    parser.add_argument(
        "--db-path",
        default=DEFAULT_DB_PATH,
        help=f"Manifest SQLite path. Defaults to {DEFAULT_DB_PATH}.",
    )
    parser.add_argument(
        "--refresh-rate",
        type=_parse_refresh_rate,
        default=DEFAULT_REFRESH_RATE_SECONDS,
        help=(
            "Dashboard refresh interval in seconds. "
            f"Defaults to {DEFAULT_REFRESH_RATE_SECONDS:g}."
        ),
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run the observer and restore the terminal cleanly on interruption."""

    args = build_parser().parse_args(argv)
    console = Console()
    try:
        run_observer(
            db_path=args.db_path,
            refresh_rate=args.refresh_rate,
        )
    except KeyboardInterrupt:
        console.print("\n[dim]Observer stopped.[/dim]")
    return 0


def _build_status_panel(
    message: str,
    db_path: str,
    *,
    style: str,
) -> Panel:
    content = Group(
        Align.center(Text(message, style=style)),
        Align.center(Text(f"Read-only source: {_display_path(db_path)}", style="dim")),
        Align.center(Text(f"Last refresh: {_current_local_time()}", style="dim")),
    )
    return Panel(
        content,
        title="Market OS Exploratory Candidate Observer",
        border_style=style,
        padding=(1, 2),
    )


def _resolve_database_path(db_path: str) -> Path:
    if not isinstance(db_path, str) or not db_path.strip():
        raise ValueError("db_path must be a non-empty string.")
    return Path(db_path).expanduser().resolve()


def _display_path(db_path: str) -> str:
    try:
        return str(_resolve_database_path(db_path))
    except ValueError:
        return str(db_path)


def _parse_refresh_rate(raw_value: str) -> float:
    try:
        return _validate_refresh_rate(float(raw_value))
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(
            "refresh rate must be a positive finite number."
        ) from exc


def _validate_refresh_rate(refresh_rate: float) -> float:
    if (
        isinstance(refresh_rate, bool)
        or not isinstance(refresh_rate, (int, float))
        or not math.isfinite(float(refresh_rate))
        or float(refresh_rate) <= 0.0
    ):
        raise ValueError("refresh_rate must be a positive finite number.")
    return float(refresh_rate)


def _current_local_time() -> str:
    return datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")


if __name__ == "__main__":
    raise SystemExit(main())
