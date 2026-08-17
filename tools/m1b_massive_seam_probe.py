r"""Massive live/history seam-parity diagnostic for Phase 5 Milestone 1B.

This deliberately isolated tool records the order in which the existing
Massive live adapter presents trades, then compares that saved evidence with
provider-native historical REST records from the same SIP-millisecond window.
It is evidence collection, not a production ordering or deduplication policy.

PowerShell examples::

    python .\tools\m1b_massive_seam_probe.py capture --symbol QQQ --event-count 500 --output .\artifacts\qqq-m1b-capture.json
    python .\tools\m1b_massive_seam_probe.py compare .\artifacts\qqq-m1b-capture.json --output .\artifacts\qqq-m1b-report-01.json
"""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import sys
from typing import (
    Any,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Optional,
    Sequence,
    TextIO,
)
from urllib.parse import parse_qs, quote, urlsplit, urlunsplit

from websockets.exceptions import WebSocketException


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_providers import (  # noqa: E402
    DEFAULT_TARGET_SYMBOL,
    MASSIVE_POLYGON_PROVIDER_ID,
    POLYGON_API_KEY_ENV_VAR,
    POLYGON_REST_MAX_PAGE_SIZE,
    PolygonHistoryClient,
    create_historical_client_from_env,
    create_trade_streamer_from_env,
)
from data_stream import (  # noqa: E402
    BaseTradeStreamer,
    DataStreamError,
    PROVIDER_EVIDENCE_KEY,
    normalize_symbol,
)


CAPTURE_SCHEMA = "market_os.m1b.massive_live_capture"
CAPTURE_SCHEMA_VERSION = 1
REPORT_SCHEMA = "market_os.m1b.massive_seam_comparison"
REPORT_SCHEMA_VERSION = 1

DEFAULT_CAPTURE_IDLE_TIMEOUT_SECONDS = 120.0
MAX_CAPTURE_PROGRESS_UPDATES = 20

PARITY_ANALYSIS_COMPLETE = "PARITY ANALYSIS COMPLETE"
HISTORICAL_OVERLAP_NOT_YET_AVAILABLE = (
    "HISTORICAL OVERLAP NOT YET AVAILABLE"
)

SUFFICIENTLY_SUPPORTED = "SUFFICIENTLY SUPPORTED"
OBSERVED_NOT_DOCUMENTED = "OBSERVED BUT NOT DOCUMENTED"
DOCUMENTED_NOT_VERIFIED = "DOCUMENTED BUT NOT EMPIRICALLY VERIFIED"
CONTRADICTED = "CONTRADICTED"
UNRESOLVED = "UNRESOLVED"
EVIDENCE_CLASSIFICATIONS = {
    SUFFICIENTLY_SUPPORTED,
    OBSERVED_NOT_DOCUMENTED,
    DOCUMENTED_NOT_VERIFIED,
    CONTRADICTED,
    UNRESOLVED,
}

_MISSING = object()
_LIVE_IDENTITY_FIELDS = ("sym", "x", "i")
_HISTORICAL_IDENTITY_FIELDS = ("exchange", "id")
_RECORD_FIELDS = (
    ("price", "p", "price", "native"),
    ("size", "s", "size", "native"),
    ("decimal_size", "ds", "decimal_size", "native"),
    ("conditions", "c", "conditions", "native"),
    ("exchange", "x", "exchange", "native"),
    ("trf", "trfi", "trf_id", "native"),
    ("tape", "z", "tape", "native"),
    ("sip_timestamp", "t", "sip_timestamp", "nanoseconds_to_milliseconds"),
    (
        "participant_timestamp",
        "pt",
        "participant_timestamp",
        "nanoseconds_to_milliseconds",
    ),
    (
        "trf_timestamp",
        "trft",
        "trf_timestamp",
        "nanoseconds_to_milliseconds",
    ),
    ("sequence", "q", "sequence_number", "native"),
    ("trade_id", "i", "id", "native"),
)
_REQUIRED_STATE_PARITY_FIELDS = {
    "price",
    "size",
    "exchange",
    "sip_timestamp",
    "trade_id",
}


class SeamProbeError(RuntimeError):
    """Raised when a diagnostic artifact or operation is invalid."""


class CaptureIdleTimeout(SeamProbeError):
    """Raised when the Massive stream yields no activity before the bound."""

    def __init__(
        self,
        *,
        symbol: str,
        captured_count: int,
        provider_activity_observed: bool,
    ) -> None:
        self.symbol = symbol
        self.captured_count = captured_count
        self.provider_activity_observed = provider_activity_observed
        if captured_count:
            message = (
                f"Capture stalled after {captured_count} trades; no provider "
                "activity arrived before the idle timeout."
            )
        elif provider_activity_observed:
            message = (
                f"Provider active, but no {symbol} trade arrived before the "
                "idle timeout."
            )
        else:
            message = "Timed out waiting for Massive WebSocket activity."
        super().__init__(message)


class CaptureConsole:
    """Render bounded capture telemetry without exposing provider payloads."""

    def __init__(self, stream: TextIO, target_count: int) -> None:
        self._stream = stream
        self._target_count = target_count
        self._progress_step = max(
            1,
            math.ceil(target_count / MAX_CAPTURE_PROGRESS_UPDATES),
        )
        self._progress_active = False
        self._completed = False
        self._rendered_width = 0
        self.captured_count = 0
        self.capture_started = False
        self.artifact_written = False

    def show_startup(
        self,
        *,
        symbol: str,
        feed: str,
        output_path: Path,
    ) -> None:
        self.capture_started = True
        self._stream.write(
            "M1B Massive seam capture\n"
            f"Symbol: {symbol}\n"
            f"Target: {self._target_count} trades\n"
            f"Feed: {feed}\n"
            f"Output: {output_path}\n"
            "Artifact is written only after a complete capture.\n"
        )
        self._stream.flush()

    def show_status(self, message: str) -> None:
        self._begin_clean_line()
        self._stream.write(message + "\n")
        self._stream.flush()
        if not self._completed:
            self._render_progress(self.captured_count, completed=False)

    def show_progress(self, captured_count: int) -> None:
        self.captured_count = captured_count
        completed = captured_count == self._target_count
        if (
            captured_count != 0
            and not completed
            and captured_count % self._progress_step != 0
        ):
            return
        self._render_progress(captured_count, completed=completed)
        self._completed = completed

    def ensure_clean_line(self) -> None:
        self._begin_clean_line()

    def mark_artifact_written(self) -> None:
        self.artifact_written = True

    def _begin_clean_line(self) -> None:
        if self._progress_active:
            self._stream.write("\n")
            self._stream.flush()
            self._progress_active = False
            self._rendered_width = 0

    def _render_progress(self, captured_count: int, *, completed: bool) -> None:
        ending = "." if completed else "..."
        message = f"Captured {captured_count} trades{ending}"
        if self._rendered_width > len(message):
            self._stream.write("\r" + " " * self._rendered_width)
        self._stream.write("\r" + message)
        self._rendered_width = len(message)
        if completed:
            self._stream.write("\n")
            self._progress_active = False
            self._rendered_width = 0
        else:
            self._progress_active = True
        self._stream.flush()


def make_capture_artifact(
    symbol: str,
    provider_records: Iterable[Mapping[str, Any]],
    *,
    capture_started_at: str,
    capture_ended_at: str,
) -> dict[str, Any]:
    """Create a versioned artifact without changing observed record order."""

    normalized_symbol = normalize_symbol(symbol)
    started_at = _require_nonempty_string(
        capture_started_at, "capture_started_at"
    )
    ended_at = _require_nonempty_string(capture_ended_at, "capture_ended_at")

    events: list[dict[str, Any]] = []
    sip_milliseconds: list[int] = []
    for capture_index, provider_record in enumerate(provider_records):
        if not isinstance(provider_record, Mapping):
            raise SeamProbeError("each live provider record must be a mapping")
        record = deepcopy(dict(provider_record))
        live_sip_ms = record.get("t", _MISSING)
        if not _is_integer(live_sip_ms):
            raise SeamProbeError(
                "each captured Massive live trade must have integer field 't'"
            )
        sip_milliseconds.append(live_sip_ms)
        events.append(
            {
                "capture_index": capture_index,
                "provider_record": record,
            }
        )

    if not events:
        raise SeamProbeError("a capture artifact must contain at least one trade")

    artifact = {
        "schema": CAPTURE_SCHEMA,
        "version": CAPTURE_SCHEMA_VERSION,
        "provider": MASSIVE_POLYGON_PROVIDER_ID,
        "symbol": normalized_symbol,
        "capture_started_at_utc": started_at,
        "capture_ended_at_utc": ended_at,
        "event_count": len(events),
        "market_time_window": {
            "sip_start_ms": min(sip_milliseconds),
            "sip_end_ms": max(sip_milliseconds),
        },
        "events": events,
    }
    _ensure_json_serializable(artifact, "capture artifact")
    return artifact


def write_capture_artifact(
    path: str | Path,
    artifact: Mapping[str, Any],
) -> None:
    """Validate and exclusively create a capture artifact.

    Exclusive creation makes a saved live sample immutable by default.  A
    later compare therefore cannot accidentally destroy the only live-order
    evidence.
    """

    validated = _validated_capture(artifact)
    _write_json_exclusive(path, validated, "capture artifact")


def load_capture_artifact(path: str | Path) -> dict[str, Any]:
    """Load and validate a capture artifact from disk."""

    artifact_path = Path(path)
    try:
        with artifact_path.open("r", encoding="utf-8") as handle:
            value = json.load(handle)
    except (OSError, json.JSONDecodeError) as exc:
        raise SeamProbeError(
            f"could not read capture artifact {artifact_path}: {exc}"
        ) from exc
    return _validated_capture(value)


def write_comparison_report(
    path: str | Path,
    report: Mapping[str, Any],
) -> None:
    """Exclusively create a deterministic comparison report."""

    if report.get("schema") != REPORT_SCHEMA:
        raise SeamProbeError("comparison report has an unexpected schema")
    if report.get("version") != REPORT_SCHEMA_VERSION:
        raise SeamProbeError("comparison report has an unexpected version")
    _write_json_exclusive(path, deepcopy(dict(report)), "comparison report")


def compare_capture(
    capture: Mapping[str, Any],
    historical_records: Sequence[Mapping[str, Any]],
    *,
    historical_available: bool = True,
    availability_reason: Optional[str] = None,
) -> dict[str, Any]:
    """Compare one saved capture with native historical records.

    This function is deterministic for identical inputs.  It neither fetches
    data nor chooses a replay, sorting, identity, condition, or deduplication
    policy.
    """

    validated_capture = _validated_capture(capture)
    if isinstance(historical_records, (str, bytes)) or not isinstance(
        historical_records, Sequence
    ):
        raise SeamProbeError("historical_records must be a sequence of mappings")
    history = []
    for record in historical_records:
        if not isinstance(record, Mapping):
            raise SeamProbeError("each historical record must be a mapping")
        history.append(deepcopy(dict(record)))

    window = deepcopy(validated_capture["market_time_window"])
    if not historical_available or not history:
        reason = availability_reason or (
            "the historical query returned no records for the captured SIP window"
            if not history
            else "historical coverage was not confirmed"
        )
        return _unavailable_report(validated_capture, window, reason)

    start_ms = window["sip_start_ms"]
    end_ms = window["sip_end_ms"]
    overlap: list[tuple[int, dict[str, Any]]] = []
    outside_window_count = 0
    for rest_index, record in enumerate(history):
        sip_timestamp = record.get("sip_timestamp", _MISSING)
        if not _is_integer(sip_timestamp):
            outside_window_count += 1
            continue
        sip_ms = sip_timestamp // 1_000_000
        if start_ms <= sip_ms <= end_ms:
            overlap.append((rest_index, record))
        else:
            outside_window_count += 1

    if not overlap:
        return _unavailable_report(
            validated_capture,
            window,
            availability_reason
            or "no historical records with integer SIP timestamps covered the captured window",
        )

    live = [
        (event["capture_index"], event["provider_record"])
        for event in validated_capture["events"]
    ]
    symbol = validated_capture["symbol"]

    identity = _analyze_identity(symbol, live, overlap)
    identity.pop("_one_to_one_pairs")
    candidate_pairs = identity.pop("_candidate_pairs")
    sip_parity = _analyze_sip_parity(candidate_pairs, live, overlap)
    sequence = _analyze_sequences(candidate_pairs, live, overlap)
    record_parity = _analyze_record_parity(candidate_pairs, live, overlap)
    identity["contradictory_record_evidence_count"] = record_parity[
        "contradictory_pair_count"
    ]
    identity["contradictory_record_evidence"] = deepcopy(
        record_parity["contradictory_pairs"]
    )
    collisions = _analyze_same_millisecond_collisions(
        symbol, live, overlap
    )
    sequence["whole_overlap_order_reproduction"] = (
        _analyze_whole_overlap_order(symbol, live, overlap)
    )
    corrections = _analyze_corrections(
        symbol, candidate_pairs, live, overlap, record_parity
    )
    classifications = _classify_assumptions(
        identity=identity,
        sequence=sequence,
        record_parity=record_parity,
        collisions=collisions,
        corrections=corrections,
    )
    # The lookup is an internal bridge used to associate correction records
    # with field comparisons.  Tuple keys are neither part of the diagnostic
    # schema nor JSON, so they must never enter the persisted report.
    record_parity.pop("_pair_by_indices", None)

    mismatch_count = (
        sip_parity["mismatch_count"]
        + record_parity["comparison_summary"]["mismatch_count"]
        + sequence["candidate_pair_sequence_parity"]["contradiction_count"]
    )
    identity_failure_count = (
        identity["one_to_many_count"]
        + identity["many_to_one_count"]
        + identity["many_to_many_count"]
        + identity["live_unmatched_count"]
        + len(identity["missing_live_identity_components"])
        + identity["historical_unmatched_evidence"][
            "strict_interior_count"
        ]
    )
    report = {
        "schema": REPORT_SCHEMA,
        "version": REPORT_SCHEMA_VERSION,
        "provider": MASSIVE_POLYGON_PROVIDER_ID,
        "symbol": symbol,
        "status": PARITY_ANALYSIS_COMPLETE,
        "analysis_performed": True,
        "parity_failure": mismatch_count > 0 or identity_failure_count > 0,
        "historical_availability": {
            "available": True,
            "reason": availability_reason,
            "requested_window": window,
            "input_record_count": len(history),
            "overlap_record_count": len(overlap),
            "outside_or_missing_sip_record_count": outside_window_count,
            "observed_overlap_window": _historical_window(overlap),
        },
        "live_capture": {
            "event_count": validated_capture["event_count"],
            "capture_started_at_utc": validated_capture[
                "capture_started_at_utc"
            ],
            "capture_ended_at_utc": validated_capture[
                "capture_ended_at_utc"
            ],
            "market_time_window": window,
        },
        "historical_overlap_evidence": [
            {
                "historical_rest_index": rest_index,
                "provider_record": deepcopy(dict(provider_record)),
            }
            for rest_index, provider_record in overlap
        ],
        "sip_time_parity": sip_parity,
        "sequence_parity": sequence,
        "identity_parity": identity,
        "record_parity": record_parity,
        "same_millisecond_collisions": collisions,
        "corrections": corrections,
        "classifications": classifications,
    }
    _ensure_json_serializable(report, "comparison report")
    return report


async def capture_massive_live(
    symbol: str,
    event_count: int,
    *,
    streamer: Optional[BaseTradeStreamer] = None,
    idle_timeout_seconds: float = DEFAULT_CAPTURE_IDLE_TIMEOUT_SECONDS,
    status_callback: Optional[Callable[[str], None]] = None,
    progress_callback: Optional[Callable[[int], None]] = None,
    idle_timer_factory: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> dict[str, Any]:
    """Capture a bounded sample from the existing Massive live adapter."""

    if not _is_positive_integer(event_count):
        raise SeamProbeError("event_count must be a positive integer")
    if not _is_positive_finite_number(idle_timeout_seconds):
        raise SeamProbeError(
            "idle_timeout_seconds must be a positive finite number"
        )
    normalized_symbol = normalize_symbol(symbol)
    active_streamer = streamer or create_trade_streamer_from_env(
        provider_name="polygon", symbol=normalized_symbol
    )
    if not isinstance(active_streamer, BaseTradeStreamer):
        raise SeamProbeError("streamer must implement BaseTradeStreamer")
    records: list[dict[str, Any]] = []
    started_at = _utc_now_text()
    payloads = active_streamer.stream_raw_payloads()
    provider_activity_observed = False
    observed_status_notifications: set[str] = set()
    if progress_callback is not None:
        progress_callback(0)
    try:
        while True:
            try:
                raw_payload = await _next_payload_before_idle(
                    payloads,
                    float(idle_timeout_seconds),
                    idle_timer_factory,
                )
            except asyncio.TimeoutError as exc:
                raise CaptureIdleTimeout(
                    symbol=normalized_symbol,
                    captured_count=len(records),
                    provider_activity_observed=provider_activity_observed,
                ) from exc
            except StopAsyncIteration:
                break

            provider_activity_observed = True
            for notification in _massive_status_notifications(
                raw_payload,
                normalized_symbol,
            ):
                if notification in observed_status_notifications:
                    continue
                observed_status_notifications.add(notification)
                if status_callback is not None:
                    status_callback(notification)

            # The adapter, not this tool, selects individual trade events.
            # Auth, status, and unrelated messages therefore never enter the
            # artifact.
            for tick in active_streamer.extract_trade_ticks(raw_payload):
                evidence = tick.get(PROVIDER_EVIDENCE_KEY)
                if not isinstance(evidence, Mapping):
                    continue
                if evidence.get("provider") != MASSIVE_POLYGON_PROVIDER_ID:
                    continue
                if evidence.get("source") != "live":
                    continue
                provider_record = evidence.get("record")
                if not isinstance(provider_record, Mapping):
                    continue
                records.append(deepcopy(dict(provider_record)))
                captured_count = len(records)
                completed = captured_count >= event_count
                ended_at = _utc_now_text() if completed else None
                if progress_callback is not None:
                    progress_callback(captured_count)
                if completed:
                    assert ended_at is not None
                    return make_capture_artifact(
                        normalized_symbol,
                        records,
                        capture_started_at=started_at,
                        capture_ended_at=ended_at,
                    )
    finally:
        close_payloads = getattr(payloads, "aclose", None)
        if callable(close_payloads):
            await close_payloads()

    raise SeamProbeError(
        "the Massive live stream ended after "
        f"{len(records)} of {event_count} requested trades; "
        "no completed capture artifact was written"
    )


async def run_capture_command(
    symbol: str,
    event_count: int,
    output_path: str | Path,
    *,
    idle_timeout_seconds: float = DEFAULT_CAPTURE_IDLE_TIMEOUT_SECONDS,
    streamer: Optional[BaseTradeStreamer] = None,
    console: Optional[CaptureConsole] = None,
    output_stream: Optional[TextIO] = None,
    idle_timer_factory: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> dict[str, Any]:
    """Run capture startup, telemetry, and all-or-nothing artifact promotion."""

    if not _is_positive_integer(event_count):
        raise SeamProbeError("event_count must be a positive integer")
    if not _is_positive_finite_number(idle_timeout_seconds):
        raise SeamProbeError(
            "idle_timeout_seconds must be a positive finite number"
        )
    normalized_symbol = normalize_symbol(symbol)
    destination = Path(output_path)
    _require_output_path_available(destination, "capture artifact")

    active_streamer = streamer or create_trade_streamer_from_env(
        provider_name="polygon",
        symbol=normalized_symbol,
    )
    if not isinstance(active_streamer, BaseTradeStreamer):
        raise SeamProbeError("streamer must implement BaseTradeStreamer")

    active_console = console or CaptureConsole(
        output_stream if output_stream is not None else sys.stdout,
        event_count,
    )
    active_console.show_startup(
        symbol=normalized_symbol,
        feed=_safe_feed_display(
            getattr(active_streamer, "websocket_url", "Massive WebSocket")
        ),
        output_path=destination,
    )
    artifact = await capture_massive_live(
        normalized_symbol,
        event_count,
        streamer=active_streamer,
        idle_timeout_seconds=idle_timeout_seconds,
        status_callback=active_console.show_status,
        progress_callback=active_console.show_progress,
        idle_timer_factory=idle_timer_factory,
    )
    write_capture_artifact(destination, artifact)
    active_console.mark_artifact_written()
    return artifact


async def _next_payload_before_idle(
    payloads: Any,
    idle_timeout_seconds: float,
    idle_timer_factory: Callable[[float], Awaitable[Any]],
) -> Any:
    """Return the next raw payload or raise after a fully cleaned idle timer."""

    next_payload = asyncio.ensure_future(payloads.__anext__())
    try:
        idle_timer = asyncio.ensure_future(
            idle_timer_factory(idle_timeout_seconds)
        )
    except BaseException:
        next_payload.cancel()
        await asyncio.gather(next_payload, return_exceptions=True)
        raise
    tasks = (next_payload, idle_timer)
    try:
        done, _ = await asyncio.wait(
            tasks,
            return_when=asyncio.FIRST_COMPLETED,
        )
        # If activity and the timer race, observable provider activity wins.
        if next_payload in done or next_payload.done():
            return next_payload.result()
        raise asyncio.TimeoutError
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def _massive_status_notifications(
    raw_payload: Any,
    symbol: str,
) -> list[str]:
    """Return only fixed messages justified by observed Massive statuses."""

    notifications: list[str] = []
    expected_channel = f"T.{symbol}"
    for record in _massive_status_records(raw_payload):
        status_value = record.get("status")
        message_value = record.get("message")
        status = (
            status_value.strip().lower()
            if isinstance(status_value, str)
            else ""
        )
        message = (
            message_value.strip().lower()
            if isinstance(message_value, str)
            else ""
        )

        if status in {"subscription_failed", "subscribe_failed"} or (
            status in {"error", "failed"} and "subscri" in message
        ):
            raise SeamProbeError(
                f"Massive subscription failed for {expected_channel}."
            )

        if status in {
            "auth_failed",
            "authentication_failed",
            "unauthorized",
            "not_authorized",
        } or (
            status in {"error", "failed"}
            and any(
                marker in message
                for marker in (
                    "auth",
                    "api key",
                    "unauthor",
                    "not authorized",
                    "permission",
                )
            )
        ):
            raise SeamProbeError(
                "Massive authentication or authorization failed."
            )

        if status in {"error", "failed"}:
            raise SeamProbeError(
                "Massive provider reported an explicit failure status."
            )

        if status == "connected":
            notifications.append("Connected.")
        elif status == "auth_success":
            notifications.append("Authentication successful.")
        elif (
            status == "success"
            and expected_channel.lower()
            in _massive_subscribed_channels(message)
        ):
            notifications.extend(
                (
                    f"Subscribed to {expected_channel}.",
                    "Waiting for trades...",
                )
            )
    return notifications


def _massive_subscribed_channels(message: str) -> set[str]:
    prefix = "subscribed to:"
    if not message.startswith(prefix):
        return set()
    return {
        channel.strip()
        for channel in message[len(prefix) :].split(",")
        if channel.strip()
    }


def _massive_status_records(raw_payload: Any) -> list[Mapping[str, Any]]:
    try:
        decoded = raw_payload
        if isinstance(decoded, bytes):
            decoded = decoded.decode("utf-8")
        if isinstance(decoded, str):
            decoded = json.loads(decoded)
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
        return []

    if isinstance(decoded, Mapping):
        candidates: Sequence[Any] = (decoded,)
    elif isinstance(decoded, Sequence) and not isinstance(
        decoded,
        (str, bytes),
    ):
        candidates = decoded
    else:
        return []
    return [
        candidate
        for candidate in candidates
        if isinstance(candidate, Mapping)
        and candidate.get("ev") == "status"
    ]


async def fetch_massive_history_window(
    symbol: str,
    sip_start_ms: int,
    sip_end_ms: int,
    *,
    max_pages: int = 20,
    client: Optional[PolygonHistoryClient] = None,
) -> dict[str, Any]:
    """Fetch native Massive REST records for one inclusive SIP-ms window.

    Returned records stay in the order delivered by REST.  The request asks
    REST for ascending SIP time solely to make the requested response ordering
    explicit; analysis independently measures sequence and nanosecond order.
    """

    if not _is_integer(sip_start_ms) or not _is_integer(sip_end_ms):
        raise SeamProbeError("historical window endpoints must be integer milliseconds")
    if sip_start_ms > sip_end_ms:
        raise SeamProbeError("historical window start must not exceed its end")
    if not _is_positive_integer(max_pages):
        raise SeamProbeError("max_pages must be a positive integer")

    normalized_symbol = normalize_symbol(symbol)
    active_client = client or create_historical_client_from_env(
        provider_name="polygon"
    )
    if not isinstance(active_client, PolygonHistoryClient):
        raise SeamProbeError("the Massive historical adapter is unavailable")

    endpoint = (
        f"{active_client.rest_api_url}/v3/trades/"
        f"{quote(normalized_symbol, safe='')}"
    )
    request_params: Mapping[str, Any] = {
        "apiKey": active_client.api_key,
        "timestamp.gte": sip_start_ms * 1_000_000,
        "timestamp.lt": (sip_end_ms + 1) * 1_000_000,
        "order": "asc",
        "sort": "timestamp",
        "limit": POLYGON_REST_MAX_PAGE_SIZE,
    }
    records: list[dict[str, Any]] = []
    seen_cursors: set[str] = set()
    page_count = 0
    exhausted = False

    async with active_client._session_factory() as session:  # noqa: SLF001
        while page_count < max_pages:
            page_count += 1
            payload = await active_client._fetch_page(  # noqa: SLF001
                session=session,
                endpoint=endpoint,
                request_params=request_params,
            )
            results = _historical_page_results(payload)
            records.extend(deepcopy(dict(record)) for record in results)
            cursor = _historical_next_cursor(payload)
            if cursor is None:
                exhausted = True
                break
            if cursor in seen_cursors:
                raise SeamProbeError(
                    "Massive historical pagination repeated a cursor"
                )
            seen_cursors.add(cursor)
            request_params = {
                "apiKey": active_client.api_key,
                "cursor": cursor,
            }

    coverage = _assess_historical_coverage(
        records,
        sip_start_ms=sip_start_ms,
        sip_end_ms=sip_end_ms,
        pagination_exhausted=exhausted,
    )
    return {
        "records": records,
        "available": coverage["available"],
        "reason": coverage["reason"],
        "requested_window": {
            "sip_start_ms": sip_start_ms,
            "sip_end_ms": sip_end_ms,
        },
        "observed_window": coverage["observed_window"],
        "page_count": page_count,
        "pagination_exhausted": exhausted,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Capture and compare Massive provider-native trade evidence for "
            "the Phase 5 M1B ordering/seam audit."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "PowerShell examples:\n"
            "  python .\\tools\\m1b_massive_seam_probe.py capture --symbol QQQ --event-count 500 --output .\\artifacts\\qqq-m1b-capture.json\n"
            "  python .\\tools\\m1b_massive_seam_probe.py compare .\\artifacts\\qqq-m1b-capture.json --output .\\artifacts\\qqq-m1b-report-01.json\n\n"
            "Capture and report paths are created exclusively and are never overwritten.\n"
            "If historical overlap is unavailable, compare writes that explicit report and returns exit code 2.\n"
            "Rerun the same saved capture later with a new --output report path."
        ),
    )
    subparsers = parser.add_subparsers(dest="mode", required=True)

    capture_parser = subparsers.add_parser(
        "capture", help="capture live adapter FIFO evidence"
    )
    capture_parser.add_argument("--symbol", default=DEFAULT_TARGET_SYMBOL)
    capture_parser.add_argument("--event-count", type=int, default=500)
    capture_parser.add_argument(
        "--idle-timeout-seconds",
        type=float,
        default=DEFAULT_CAPTURE_IDLE_TIMEOUT_SECONDS,
        help=(
            "abort an incomplete capture after this many seconds without a "
            "provider payload (default: 120)"
        ),
    )
    capture_parser.add_argument("--output", required=True, type=Path)

    compare_parser = subparsers.add_parser(
        "compare", help="compare a saved capture with historical REST"
    )
    compare_parser.add_argument("capture_artifact", type=Path)
    compare_parser.add_argument("--output", required=True, type=Path)
    compare_parser.add_argument("--max-pages", type=int, default=20)
    return parser


def main(
    argv: Optional[Sequence[str]] = None,
    *,
    capture_streamer: Optional[BaseTradeStreamer] = None,
    idle_timer_factory: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    runtime_environment_loader: Optional[Callable[[], None]] = None,
    async_runner: Optional[Callable[[Awaitable[Any]], Any]] = None,
    history_window_fetcher: Optional[Callable[..., Awaitable[Any]]] = None,
) -> int:
    """Run the narrow two-mode command-line diagnostic."""

    parser = build_parser()
    args = parser.parse_args(argv)
    capture_console: Optional[CaptureConsole] = None
    try:
        run_async = async_runner if async_runner is not None else asyncio.run
        environment_loader = (
            runtime_environment_loader
            if runtime_environment_loader is not None
            else _load_existing_runtime_environment
        )
        environment_loader()
        if args.mode == "capture":
            capture_console = CaptureConsole(sys.stdout, args.event_count)
            artifact = run_async(
                run_capture_command(
                    args.symbol,
                    args.event_count,
                    args.output,
                    idle_timeout_seconds=args.idle_timeout_seconds,
                    streamer=capture_streamer,
                    console=capture_console,
                    idle_timer_factory=idle_timer_factory,
                )
            )
            print(
                f"Captured {artifact['event_count']} {artifact['symbol']} "
                f"trades to {args.output}"
            )
            return 0

        _require_output_path_available(args.output, "comparison report")
        capture = load_capture_artifact(args.capture_artifact)
        window = capture["market_time_window"]
        fetch_history = (
            history_window_fetcher
            if history_window_fetcher is not None
            else fetch_massive_history_window
        )
        fetch = run_async(
            fetch_history(
                capture["symbol"],
                window["sip_start_ms"],
                window["sip_end_ms"],
                max_pages=args.max_pages,
            )
        )
        report = compare_capture(
            capture,
            fetch["records"],
            historical_available=fetch["available"],
            availability_reason=fetch["reason"],
        )
        write_comparison_report(args.output, report)
        print(f"{report['status']}: {args.output}")
        return 0 if report["analysis_performed"] else 2
    except KeyboardInterrupt:
        if args.mode == "capture":
            if capture_console is not None:
                capture_console.ensure_clean_line()
            captured_count = (
                capture_console.captured_count
                if capture_console is not None
                else 0
            )
            print("M1B capture interrupted by user.", file=sys.stderr)
            print(
                f"Captured {captured_count} trades.",
                file=sys.stderr,
            )
            capture_artifact_written = _completed_capture_was_written(
                capture_console,
                args.output,
                args.symbol,
                args.event_count,
            )
            if capture_artifact_written:
                print(
                    f"Completed capture artifact was written to {args.output}.",
                    file=sys.stderr,
                )
            else:
                print(
                    "No completed capture artifact was written.",
                    file=sys.stderr,
                )
        else:
            print("M1B compare interrupted by user.", file=sys.stderr)
        return 130
    except (
        DataStreamError,
        SeamProbeError,
        OSError,
        WebSocketException,
    ) as exc:
        if capture_console is not None:
            capture_console.ensure_clean_line()
        print(
            "M1B diagnostic error: " + _redact_runtime_secret(str(exc)),
            file=sys.stderr,
        )
        if capture_console is not None:
            print(
                f"Captured {capture_console.captured_count} trades.",
                file=sys.stderr,
            )
            capture_artifact_written = _completed_capture_was_written(
                capture_console,
                args.output,
                args.symbol,
                args.event_count,
            )
            if capture_artifact_written:
                print(
                    f"Completed capture artifact was written to {args.output}.",
                    file=sys.stderr,
                )
            else:
                print(
                    "No completed capture artifact was written.",
                    file=sys.stderr,
                )
        return 1


def _completed_capture_was_written(
    console: Optional[CaptureConsole],
    output_path: Path,
    symbol: str,
    event_count: int,
) -> bool:
    if console is None or not console.capture_started:
        return False
    if console.artifact_written:
        return True
    try:
        artifact = load_capture_artifact(output_path)
        return (
            artifact["symbol"] == normalize_symbol(symbol)
            and artifact["event_count"] == event_count
        )
    except (DataStreamError, SeamProbeError, OSError):
        return False


def _validated_capture(artifact: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(artifact, Mapping):
        raise SeamProbeError("capture artifact must be a mapping")
    value = deepcopy(dict(artifact))
    if value.get("schema") != CAPTURE_SCHEMA:
        raise SeamProbeError("capture artifact has an unexpected schema")
    if value.get("version") != CAPTURE_SCHEMA_VERSION:
        raise SeamProbeError("capture artifact has an unexpected version")
    if value.get("provider") != MASSIVE_POLYGON_PROVIDER_ID:
        raise SeamProbeError("capture artifact has an unexpected provider")
    value["symbol"] = normalize_symbol(value.get("symbol", ""))
    _require_nonempty_string(
        value.get("capture_started_at_utc"), "capture_started_at_utc"
    )
    _require_nonempty_string(
        value.get("capture_ended_at_utc"), "capture_ended_at_utc"
    )
    events = value.get("events")
    if isinstance(events, (str, bytes)) or not isinstance(events, Sequence):
        raise SeamProbeError("capture artifact events must be a sequence")
    if not events:
        raise SeamProbeError("capture artifact must contain at least one event")
    if value.get("event_count") != len(events):
        raise SeamProbeError("capture artifact event_count does not match events")

    sip_milliseconds: list[int] = []
    normalized_events: list[dict[str, Any]] = []
    for expected_index, event in enumerate(events):
        if not isinstance(event, Mapping):
            raise SeamProbeError("capture event must be a mapping")
        if event.get("capture_index") != expected_index:
            raise SeamProbeError(
                "capture indices must be contiguous and preserve list order"
            )
        record = event.get("provider_record")
        if not isinstance(record, Mapping):
            raise SeamProbeError("capture provider_record must be a mapping")
        copied_record = deepcopy(dict(record))
        sip_ms = copied_record.get("t", _MISSING)
        if not _is_integer(sip_ms):
            raise SeamProbeError("captured live field 't' must be an integer")
        sip_milliseconds.append(sip_ms)
        normalized_events.append(
            {
                "capture_index": expected_index,
                "provider_record": copied_record,
            }
        )
    value["events"] = normalized_events

    expected_window = {
        "sip_start_ms": min(sip_milliseconds),
        "sip_end_ms": max(sip_milliseconds),
    }
    if value.get("market_time_window") != expected_window:
        raise SeamProbeError(
            "capture market_time_window does not match native live timestamps"
        )
    _ensure_json_serializable(value, "capture artifact")
    return value


def _unavailable_report(
    capture: Mapping[str, Any],
    window: Mapping[str, Any],
    reason: str,
) -> dict[str, Any]:
    classifications = [
        {
            "assumption": assumption,
            "classification": UNRESOLVED,
            "basis": "historical overlap was not available; no parity inference was made",
        }
        for assumption in _IMPORTANT_ASSUMPTIONS
    ]
    report = {
        "schema": REPORT_SCHEMA,
        "version": REPORT_SCHEMA_VERSION,
        "provider": MASSIVE_POLYGON_PROVIDER_ID,
        "symbol": capture["symbol"],
        "status": HISTORICAL_OVERLAP_NOT_YET_AVAILABLE,
        "analysis_performed": False,
        "parity_failure": False,
        "historical_availability": {
            "available": False,
            "reason": str(reason),
            "requested_window": deepcopy(dict(window)),
        },
        "live_capture": {
            "event_count": capture["event_count"],
            "capture_started_at_utc": capture["capture_started_at_utc"],
            "capture_ended_at_utc": capture["capture_ended_at_utc"],
            "market_time_window": deepcopy(dict(window)),
        },
        "historical_overlap_evidence": None,
        "sip_time_parity": None,
        "sequence_parity": None,
        "identity_parity": None,
        "record_parity": None,
        "same_millisecond_collisions": None,
        "corrections": None,
        "classifications": classifications,
    }
    _ensure_json_serializable(report, "comparison report")
    return report


def _analyze_identity(
    requested_symbol: str,
    live: Sequence[tuple[int, Mapping[str, Any]]],
    history: Sequence[tuple[int, Mapping[str, Any]]],
) -> dict[str, Any]:
    live_groups: dict[tuple[Any, ...], list[int]] = defaultdict(list)
    history_groups: dict[tuple[Any, ...], list[int]] = defaultdict(list)
    descriptors: dict[tuple[Any, ...], dict[str, Any]] = {}
    missing_live: list[dict[str, Any]] = []
    missing_history: list[dict[str, Any]] = []
    live_trf_missing = 0
    historical_trf_missing = 0

    for live_pos, (capture_index, record) in enumerate(live):
        key, descriptor, missing = _live_identity(record)
        if "trfi" not in record:
            live_trf_missing += 1
        if key is None:
            missing_live.append(
                {
                    "capture_index": capture_index,
                    "missing_required_fields": missing,
                }
            )
            continue
        live_groups[key].append(live_pos)
        descriptors[key] = descriptor

    for historical_pos, (rest_index, record) in enumerate(history):
        key, descriptor, missing = _historical_identity(
            requested_symbol, record
        )
        if "trf_id" not in record:
            historical_trf_missing += 1
        if key is None:
            missing_history.append(
                {
                    "rest_index": rest_index,
                    "missing_required_fields": missing,
                }
            )
            continue
        history_groups[key].append(historical_pos)
        descriptors.setdefault(key, descriptor)

    matched_keys = [key for key in live_groups if key in history_groups]
    groups: list[dict[str, Any]] = []
    one_to_one_pairs: list[tuple[int, int]] = []
    candidate_pairs: list[tuple[int, int, str]] = []
    one_to_many = 0
    many_to_one = 0
    many_to_many = 0
    one_to_one = 0
    for key in matched_keys:
        live_positions = live_groups[key]
        historical_positions = history_groups[key]
        if len(live_positions) == 1 and len(historical_positions) == 1:
            relationship = "one_to_one"
            one_to_one += 1
            one_to_one_pairs.append(
                (live_positions[0], historical_positions[0])
            )
        elif len(live_positions) == 1:
            relationship = "one_to_many"
            one_to_many += 1
        elif len(historical_positions) == 1:
            relationship = "many_to_one"
            many_to_one += 1
        else:
            relationship = "many_to_many"
            many_to_many += 1
        for live_position in live_positions:
            for historical_position in historical_positions:
                candidate_pairs.append(
                    (live_position, historical_position, relationship)
                )
        groups.append(
            {
                "candidate_identity": descriptors[key],
                "relationship": relationship,
                "live_capture_indices": [
                    live[position][0] for position in live_positions
                ],
                "historical_rest_indices": [
                    history[position][0] for position in historical_positions
                ],
                "candidate_comparison_count": (
                    len(live_positions) * len(historical_positions)
                ),
            }
        )

    live_unmatched = sum(
        len(positions)
        for key, positions in live_groups.items()
        if key not in history_groups
    )
    history_unmatched = sum(
        len(positions)
        for key, positions in history_groups.items()
        if key not in live_groups
    )
    live_sip_values = [
        record["t"]
        for _, record in live
        if _is_integer(record.get("t", _MISSING))
    ]
    capture_start_ms = min(live_sip_values)
    capture_end_ms = max(live_sip_values)
    live_t_order = _numeric_order_diagnostics(
        [
            (capture_index, record.get("t", _MISSING))
            for capture_index, record in live
        ],
        index_name="capture_index",
    )
    strict_interior_gate_open = (
        live_t_order["numeric_nondecreasing"] is True
    )
    boundary_unmatched: list[dict[str, Any]] = []
    strict_interior_unmatched: list[dict[str, Any]] = []
    unknown_time_unmatched: list[dict[str, Any]] = []
    for key, positions in history_groups.items():
        if key in live_groups:
            continue
        for historical_pos in positions:
            rest_index, record = history[historical_pos]
            sip_timestamp = record.get("sip_timestamp", _MISSING)
            evidence = {
                "historical_rest_index": rest_index,
                "candidate_identity": descriptors[key],
                "sip_timestamp": _describe_optional(sip_timestamp),
            }
            if not _is_integer(sip_timestamp):
                unknown_time_unmatched.append(evidence)
                continue
            sip_ms = sip_timestamp // 1_000_000
            evidence["sip_millisecond"] = sip_ms
            if sip_ms in {capture_start_ms, capture_end_ms}:
                boundary_unmatched.append(evidence)
            elif (
                strict_interior_gate_open
                and capture_start_ms < sip_ms < capture_end_ms
            ):
                strict_interior_unmatched.append(evidence)
            else:
                unknown_time_unmatched.append(evidence)
    return {
        "candidate_exact_key_group_count": len(matched_keys),
        "candidate_pair_count": sum(
            min(len(live_groups[key]), len(history_groups[key]))
            for key in matched_keys
        ),
        "one_to_one_count": one_to_one,
        "one_to_many_count": one_to_many,
        "many_to_one_count": many_to_one,
        "many_to_many_count": many_to_many,
        "live_unmatched_count": live_unmatched,
        "historical_unmatched_count": history_unmatched,
        "historical_unmatched_evidence": {
            "boundary_count": len(boundary_unmatched),
            "boundary_records": boundary_unmatched,
            "strict_interior_count": len(strict_interior_unmatched),
            "strict_interior_records": strict_interior_unmatched,
            "unknown_scope_count": len(unknown_time_unmatched),
            "unknown_scope_records": unknown_time_unmatched,
            "strict_interior_contradiction_gate": {
                "open": strict_interior_gate_open,
                "required_evidence": (
                    "live t is complete and nondecreasing in capture/FIFO order"
                ),
                "live_t_vs_capture_index": live_t_order,
                "basis": (
                    "strict-interior SIP milliseconds are treated as causal "
                    "coverage only when live compatibility t is complete and "
                    "nondecreasing; otherwise would-be interior unmatched REST "
                    "records remain unknown-scope evidence"
                ),
            },
            "boundary_basis": (
                "event-count capture starts and ends inside millisecond buckets; "
                "unmatched REST events at those milliseconds may be clipped live evidence"
            ),
            "strict_interior_basis": (
                "the live capture spans strict-interior milliseconds, so unmatched "
                "REST identities there contradict complete live/history event-state parity"
            ),
        },
        "missing_live_identity_components": missing_live,
        "missing_historical_identity_components": missing_history,
        "optional_trf_presence": {
            "live_present_count": len(live) - live_trf_missing,
            "live_missing_count": live_trf_missing,
            "historical_present_count": len(history)
            - historical_trf_missing,
            "historical_missing_count": historical_trf_missing,
        },
        "matched_groups": groups,
        "contradictory_record_evidence_count": 0,
        "contradictory_record_evidence": [],
        "_one_to_one_pairs": one_to_one_pairs,
        "_candidate_pairs": candidate_pairs,
    }


def _analyze_sip_parity(
    pairs: Sequence[tuple[int, int, str]],
    live: Sequence[tuple[int, Mapping[str, Any]]],
    history: Sequence[tuple[int, Mapping[str, Any]]],
) -> dict[str, Any]:
    comparisons: list[dict[str, Any]] = []
    equal_count = 0
    mismatch_count = 0
    unavailable_count = 0
    for live_pos, historical_pos, relationship in pairs:
        capture_index, live_record = live[live_pos]
        rest_index, historical_record = history[historical_pos]
        live_value = live_record.get("t", _MISSING)
        historical_value = historical_record.get("sip_timestamp", _MISSING)
        if not _is_integer(live_value) or not _is_integer(historical_value):
            result = "UNAVAILABLE"
            unavailable_count += 1
            mapped_value = None
        else:
            mapped_value = historical_value // 1_000_000
            if type(live_value) is type(mapped_value) and live_value == mapped_value:
                result = "EQUAL"
                equal_count += 1
            else:
                result = "MISMATCH"
                mismatch_count += 1
        comparisons.append(
            {
                "capture_index": capture_index,
                "historical_rest_index": rest_index,
                "identity_relationship": relationship,
                "ambiguous_identity_match": relationship != "one_to_one",
                "live_t": _describe_field(live_record, "t"),
                "historical_sip_timestamp": _describe_field(
                    historical_record, "sip_timestamp"
                ),
                "historical_sip_milliseconds": mapped_value,
                "result": result,
            }
        )
    return {
        "comparison_count": len(comparisons),
        "equal_count": equal_count,
        "mismatch_count": mismatch_count,
        "unavailable_count": unavailable_count,
        "timestamp_equality_is_identity_proof": False,
        "live_t_vs_capture_index": _numeric_order_diagnostics(
            [
                (capture_index, record.get("t", _MISSING))
                for capture_index, record in live
            ],
            index_name="capture_index",
        ),
        "comparisons": comparisons,
    }


def _analyze_sequences(
    pairs: Sequence[tuple[int, int, str]],
    live: Sequence[tuple[int, Mapping[str, Any]]],
    history: Sequence[tuple[int, Mapping[str, Any]]],
) -> dict[str, Any]:
    live_values = [record.get("q", _MISSING) for _, record in live]
    historical_values = [
        record.get("sequence_number", _MISSING) for _, record in history
    ]
    live_summary = _sequence_summary(
        [(capture_index, record.get("q", _MISSING)) for capture_index, record in live],
        index_name="capture_index",
    )
    rest_summary = _sequence_summary(
        [
            (rest_index, record.get("sequence_number", _MISSING))
            for rest_index, record in history
        ],
        index_name="rest_index",
    )
    sip_ordered = sorted(
        history,
        key=lambda item: (
            0,
            item[1]["sip_timestamp"],
            item[0],
        )
        if _is_integer(item[1].get("sip_timestamp", _MISSING))
        else (1, 0, item[0]),
    )
    sip_order_summary = _sequence_summary(
        [
            (rest_index, record.get("sequence_number", _MISSING))
            for rest_index, record in sip_ordered
        ],
        index_name="rest_index_in_sip_ns_order",
    )

    live_present_tokens = [
        _typed_token(value) for value in live_values if value is not _MISSING
    ]
    history_present_tokens = [
        _typed_token(value)
        for value in historical_values
        if value is not _MISSING
    ]
    live_token_set = set(live_present_tokens)
    history_token_set = set(history_present_tokens)

    pair_comparisons: list[dict[str, Any]] = []
    equal_count = 0
    contradiction_count = 0
    missing_count = 0
    ambiguous_count = 0
    unambiguous_equal_count = 0
    unambiguous_contradiction_count = 0
    unambiguous_missing_count = 0
    for live_pos, historical_pos, relationship in pairs:
        capture_index, live_record = live[live_pos]
        rest_index, historical_record = history[historical_pos]
        live_value = live_record.get("q", _MISSING)
        historical_value = historical_record.get("sequence_number", _MISSING)
        if live_value is _MISSING or historical_value is _MISSING:
            result = "MISSING"
            missing_count += 1
        elif _native_equal(live_value, historical_value):
            result = "EQUAL"
            equal_count += 1
        else:
            result = "CONTRADICTION"
            contradiction_count += 1
        ambiguous = relationship != "one_to_one"
        if ambiguous:
            ambiguous_count += 1
        elif result == "EQUAL":
            unambiguous_equal_count += 1
        elif result == "CONTRADICTION":
            unambiguous_contradiction_count += 1
        else:
            unambiguous_missing_count += 1
        pair_comparisons.append(
            {
                "capture_index": capture_index,
                "historical_rest_index": rest_index,
                "identity_relationship": relationship,
                "ambiguous_identity_match": ambiguous,
                "live_q": _describe_field(live_record, "q"),
                "historical_sequence_number": _describe_field(
                    historical_record, "sequence_number"
                ),
                "result": result,
            }
        )

    return {
        "live_q": live_summary,
        "historical_sequence_in_rest_order": rest_summary,
        "historical_sequence_in_sip_nanosecond_order": sip_order_summary,
        "cross_seen": {
            "live_q_observed_historically_count": sum(
                token in history_token_set for token in live_present_tokens
            ),
            "live_q_observed_historically_proportion": _proportion(
                sum(token in history_token_set for token in live_present_tokens),
                len(live_present_tokens),
            ),
            "historical_sequence_observed_live_count": sum(
                token in live_token_set for token in history_present_tokens
            ),
            "historical_sequence_observed_live_proportion": _proportion(
                sum(token in live_token_set for token in history_present_tokens),
                len(history_present_tokens),
            ),
        },
        "candidate_pair_sequence_parity": {
            "comparison_count": len(pair_comparisons),
            "equal_count": equal_count,
            "contradiction_count": contradiction_count,
            "missing_count": missing_count,
            "ambiguous_candidate_comparison_count": ambiguous_count,
            "unambiguous_equal_count": unambiguous_equal_count,
            "unambiguous_contradiction_count": (
                unambiguous_contradiction_count
            ),
            "unambiguous_missing_count": unambiguous_missing_count,
            "comparisons": pair_comparisons,
        },
        "sequence_is_production_order": False,
    }


def _analyze_record_parity(
    pairs: Sequence[tuple[int, int, str]],
    live: Sequence[tuple[int, Mapping[str, Any]]],
    history: Sequence[tuple[int, Mapping[str, Any]]],
) -> dict[str, Any]:
    records: list[dict[str, Any]] = []
    status_counts: Counter[str] = Counter()
    contradictory_pairs: list[dict[str, Any]] = []
    pair_by_indices: dict[tuple[int, int], dict[str, Any]] = {}
    ambiguous_candidate_pair_count = 0
    unambiguous_contradictory_pair_count = 0
    ambiguous_contradictory_pair_count = 0
    asymmetric_pair_count = 0
    missing_required_pair_count = 0
    for live_pos, historical_pos, relationship in pairs:
        capture_index, live_record = live[live_pos]
        rest_index, historical_record = history[historical_pos]
        field_results: dict[str, Any] = {}
        mismatch_fields: list[str] = []
        asymmetric_fields: list[str] = []
        missing_required_fields: list[str] = []
        for label, live_field, historical_field, comparison_kind in _RECORD_FIELDS:
            result = _compare_native_fields(
                live_record,
                live_field,
                historical_record,
                historical_field,
                comparison_kind=comparison_kind,
            )
            field_results[label] = result
            status_counts[result["result"]] += 1
            if result["result"] in {
                "MISMATCH",
                "REPRESENTATION_MISMATCH",
                "VALUE_AND_REPRESENTATION_MISMATCH",
            }:
                mismatch_fields.append(label)
            if result["result"] in {
                "MISSING_LIVE",
                "MISSING_HISTORICAL",
            }:
                asymmetric_fields.append(label)
            if (
                label in _REQUIRED_STATE_PARITY_FIELDS
                and result["result"]
                in {
                    "MISSING_LIVE",
                    "MISSING_HISTORICAL",
                    "MISSING_BOTH",
                }
            ):
                missing_required_fields.append(label)
        ambiguous = relationship != "one_to_one"
        if ambiguous:
            ambiguous_candidate_pair_count += 1
        if asymmetric_fields:
            asymmetric_pair_count += 1
        if missing_required_fields:
            missing_required_pair_count += 1
        entry = {
            "capture_index": capture_index,
            "historical_rest_index": rest_index,
            "identity_relationship": relationship,
            "ambiguous_identity_match": ambiguous,
            "mismatch_fields": mismatch_fields,
            "asymmetric_fields": asymmetric_fields,
            "missing_required_fields": missing_required_fields,
            "fields": field_results,
        }
        records.append(entry)
        pair_by_indices[(capture_index, rest_index)] = entry
        if mismatch_fields:
            if ambiguous:
                ambiguous_contradictory_pair_count += 1
            else:
                unambiguous_contradictory_pair_count += 1
            contradictory_pairs.append(
                {
                    "capture_index": capture_index,
                    "historical_rest_index": rest_index,
                    "identity_relationship": relationship,
                    "ambiguous_identity_match": ambiguous,
                    "mismatch_fields": mismatch_fields,
                }
            )

    mismatch_count = sum(
        status_counts[name]
        for name in (
            "MISMATCH",
            "REPRESENTATION_MISMATCH",
            "VALUE_AND_REPRESENTATION_MISMATCH",
        )
    )
    return {
        "candidate_comparison_count": len(records),
        "one_to_one_pair_count": len(records)
        - ambiguous_candidate_pair_count,
        "ambiguous_candidate_comparison_count": (
            ambiguous_candidate_pair_count
        ),
        "asymmetric_pair_count": asymmetric_pair_count,
        "missing_required_pair_count": missing_required_pair_count,
        "comparison_summary": {
            "equal_count": status_counts["EQUAL"],
            "mismatch_count": mismatch_count,
            "missing_live_count": status_counts["MISSING_LIVE"],
            "missing_historical_count": status_counts[
                "MISSING_HISTORICAL"
            ],
            "missing_both_count": status_counts["MISSING_BOTH"],
            "status_counts": dict(sorted(status_counts.items())),
        },
        "contradictory_pair_count": len(contradictory_pairs),
        "unambiguous_contradictory_pair_count": (
            unambiguous_contradictory_pair_count
        ),
        "ambiguous_contradictory_pair_count": (
            ambiguous_contradictory_pair_count
        ),
        "contradictory_pairs": contradictory_pairs,
        "records": records,
        "_pair_by_indices": pair_by_indices,
    }


def _analyze_same_millisecond_collisions(
    requested_symbol: str,
    live: Sequence[tuple[int, Mapping[str, Any]]],
    history: Sequence[tuple[int, Mapping[str, Any]]],
) -> dict[str, Any]:
    live_buckets: dict[int, list[tuple[int, Mapping[str, Any]]]] = defaultdict(list)
    history_buckets: dict[int, list[tuple[int, Mapping[str, Any]]]] = defaultdict(list)
    for item in live:
        sip_ms = item[1].get("t", _MISSING)
        if _is_integer(sip_ms):
            live_buckets[sip_ms].append(item)
    for item in history:
        sip_ns = item[1].get("sip_timestamp", _MISSING)
        if _is_integer(sip_ns):
            history_buckets[sip_ns // 1_000_000].append(item)

    collision_ms = sorted(
        millisecond
        for millisecond in set(live_buckets) | set(history_buckets)
        if len(live_buckets[millisecond]) > 1
        or len(history_buckets[millisecond]) > 1
    )
    buckets: list[dict[str, Any]] = []
    for sip_ms in collision_ms:
        live_items = live_buckets[sip_ms]
        historical_items = history_buckets[sip_ms]
        live_order = [
            _live_order_entry(record, capture_index)
            for capture_index, record in live_items
        ]
        sip_ties = _indexed_value_ties(
            historical_items,
            field="sip_timestamp",
            index_label="historical_rest_indices",
        )
        sip_order = sorted(
            historical_items,
            key=lambda item: (item[1]["sip_timestamp"], item[0]),
        )
        historical_sip_order = [
            _historical_order_entry(requested_symbol, record, rest_index)
            for rest_index, record in sip_order
        ]
        historical_sequence_ties = _indexed_value_ties(
            historical_items,
            field="sequence_number",
            index_label="historical_rest_indices",
        )
        live_sequence_ties = _indexed_value_ties(
            live_items,
            field="q",
            index_label="live_capture_indices",
        )
        sequence_values_available = all(
            _is_integer(record.get("sequence_number", _MISSING))
            for _, record in historical_items
        ) and all(
            _is_integer(record.get("q", _MISSING))
            for _, record in live_items
        )
        historical_sequence_order = None
        if sequence_values_available:
            sequence_order = sorted(
                historical_items,
                key=lambda item: (item[1]["sequence_number"], item[0]),
            )
            historical_sequence_order = [
                _historical_order_entry(
                    requested_symbol, record, rest_index
                )
                for rest_index, record in sequence_order
            ]

        live_keys = [_live_identity(record)[0] for _, record in live_items]
        sip_keys = [
            _historical_identity(requested_symbol, record)[0]
            for _, record in sip_order
        ]
        sequence_keys = (
            [
                _historical_identity(requested_symbol, record)[0]
                for _, record in sequence_order
            ]
            if sequence_values_available
            else None
        )
        duplicate_candidate_identities = {
            "live": _has_duplicate_identity(live_keys),
            "historical": _has_duplicate_identity(sip_keys),
        }
        identity_sets_align = _unique_identity_sets_align(
            live_keys, sip_keys
        )
        sequence_value_parity_complete = _sequence_values_match_by_identity(
            requested_symbol, live_items, historical_items
        )
        ambiguity_reasons: list[str] = []
        if not identity_sets_align:
            ambiguity_reasons.append(
                "candidate identity sets were missing, duplicated, or unequal"
            )
        if sip_ties:
            ambiguity_reasons.append(
                "historical SIP nanoseconds contained ties"
            )
        if not sequence_values_available:
            ambiguity_reasons.append(
                "live q or historical sequence evidence was missing/noninteger"
            )
        if historical_sequence_ties or live_sequence_ties:
            ambiguity_reasons.append(
                "live or historical sequence evidence contained ties"
            )
        if sequence_value_parity_complete is False:
            ambiguity_reasons.append(
                "live q did not correspond exactly to historical sequence by identity"
            )
        sip_matches = (
            _identity_orders_match(live_keys, sip_keys)
            if identity_sets_align and not sip_ties
            else None
        )
        sequence_matches = (
            _identity_orders_match(live_keys, sequence_keys)
            if (
                identity_sets_align
                and sequence_keys is not None
                and not historical_sequence_ties
                and not live_sequence_ties
                and sequence_value_parity_complete is True
            )
            else None
        )
        classification, basis = _classify_bucket_order(
            sip_matches, sequence_matches
        )
        buckets.append(
            {
                "sip_millisecond": sip_ms,
                "live_trade_count": len(live_items),
                "historical_trade_count": len(historical_items),
                "live_capture_fifo_order": live_order,
                "historical_sip_nanosecond_order": historical_sip_order,
                "historical_sequence_order": historical_sequence_order,
                "sip_nanosecond_ties": sip_ties,
                "historical_sequence_ties": historical_sequence_ties,
                "live_q_ties": live_sequence_ties,
                "duplicate_candidate_identities": (
                    duplicate_candidate_identities
                ),
                "sequence_value_parity_complete": (
                    sequence_value_parity_complete
                ),
                "ordering_ambiguity_reasons": ambiguity_reasons,
                "rest_index_used_only_as_display_tie_breaker": True,
                "sip_nanosecond_order_matches_live": sip_matches,
                "historical_sequence_order_matches_live": sequence_matches,
                "observed_order_reproducibility": {
                    "classification": classification,
                    "basis": basis,
                },
            }
        )

    return {
        "bucket_count": len(buckets),
        "live_collision_bucket_count": sum(
            len(live_buckets[millisecond]) > 1 for millisecond in collision_ms
        ),
        "historical_collision_bucket_count": sum(
            len(history_buckets[millisecond]) > 1
            for millisecond in collision_ms
        ),
        "buckets": buckets,
    }


def _analyze_corrections(
    requested_symbol: str,
    pairs: Sequence[tuple[int, int, str]],
    live: Sequence[tuple[int, Mapping[str, Any]]],
    history: Sequence[tuple[int, Mapping[str, Any]]],
    record_parity: Mapping[str, Any],
) -> dict[str, Any]:
    pair_lookup: dict[int, list[tuple[int, str]]] = defaultdict(list)
    for live_pos, historical_pos, relationship in pairs:
        pair_lookup[historical_pos].append((live_pos, relationship))
    parity_lookup = record_parity["_pair_by_indices"]
    records: list[dict[str, Any]] = []
    nonzero_count = 0
    ambiguous_correction_count = 0
    zero_count = 0
    for historical_pos, (rest_index, historical_record) in enumerate(history):
        if "correction" not in historical_record:
            continue
        correction = historical_record["correction"]
        if _is_integer(correction) and correction == 0:
            zero_count += 1
        elif _is_integer(correction):
            nonzero_count += 1
        else:
            ambiguous_correction_count += 1
        candidate_live = pair_lookup.get(historical_pos, [])
        candidate_comparisons: list[dict[str, Any]] = []
        for live_pos, relationship in candidate_live:
            capture_index = live[live_pos][0]
            parity = parity_lookup.get((capture_index, rest_index))
            candidate_comparisons.append(
                {
                    "capture_index": capture_index,
                    "identity_relationship": relationship,
                    "ambiguous_identity_match": (
                        relationship != "one_to_one"
                    ),
                    "mismatch_fields": (
                        parity["mismatch_fields"]
                        if parity is not None
                        else None
                    ),
                }
            )
        unambiguous = [
            comparison
            for comparison in candidate_comparisons
            if not comparison["ambiguous_identity_match"]
        ]
        matched_live_capture_index = (
            unambiguous[0]["capture_index"]
            if len(unambiguous) == 1
            else None
        )
        _, identity_descriptor, identity_missing = _historical_identity(
            requested_symbol, historical_record
        )
        records.append(
            {
                "historical_rest_index": rest_index,
                "correction": _native_description(correction),
                "candidate_identity": identity_descriptor,
                "missing_identity_components": identity_missing,
                "matched_live_capture_index": matched_live_capture_index,
                "candidate_live_capture_indices": [
                    comparison["capture_index"]
                    for comparison in candidate_comparisons
                ],
                "candidate_record_comparisons": candidate_comparisons,
                "matched_record_mismatch_fields": (
                    unambiguous[0]["mismatch_fields"]
                    if len(unambiguous) == 1
                    else None
                ),
            }
        )
    return {
        "records_with_correction_field_count": len(records),
        "records_with_zero_correction_count": zero_count,
        "records_with_nonzero_correction_count": nonzero_count,
        "records_with_ambiguous_correction_count": (
            ambiguous_correction_count
        ),
        "records": records,
        "point_in_time_live_state_equivalence": {
            "classification": UNRESOLVED,
            "basis": (
                "historical correction state is preserved but the live schema "
                "does not provide an equivalent point-in-time correction history"
            ),
        },
    }


_IMPORTANT_ASSUMPTIONS = (
    "live q corresponds to REST sequence_number",
    "candidate trade identity corresponds across interfaces",
    "historical SIP and sequence can reproduce observed live order",
    "same-millisecond ordering is reconstructable",
    "REST represents the same event state observed live",
    "a seam deduplication identity can be formed safely",
)


def _classify_assumptions(
    *,
    identity: Mapping[str, Any],
    sequence: Mapping[str, Any],
    record_parity: Mapping[str, Any],
    collisions: Mapping[str, Any],
    corrections: Mapping[str, Any],
) -> list[dict[str, str]]:
    pair_sequence = sequence["candidate_pair_sequence_parity"]
    if pair_sequence["unambiguous_contradiction_count"]:
        sequence_class = CONTRADICTED
        sequence_basis = "candidate one-to-one records had unequal native sequence values"
    elif pair_sequence["ambiguous_candidate_comparison_count"]:
        sequence_class = UNRESOLVED
        sequence_basis = "identity collisions made sequence correspondence ambiguous"
    elif pair_sequence["unambiguous_missing_count"]:
        sequence_class = UNRESOLVED
        sequence_basis = "one or more candidate pairs lacked live or historical sequence evidence"
    elif pair_sequence["unambiguous_equal_count"]:
        sequence_class = OBSERVED_NOT_DOCUMENTED
        sequence_basis = "equal native sequence values were observed in this bounded sample"
    else:
        sequence_class = UNRESOLVED
        sequence_basis = "no unambiguous candidate pair supplied comparable sequence evidence"

    collision_count = (
        identity["one_to_many_count"]
        + identity["many_to_one_count"]
        + identity["many_to_many_count"]
    )
    unmatched_history = identity["historical_unmatched_evidence"]
    if (
        collision_count
        or identity["live_unmatched_count"]
        or identity["missing_live_identity_components"]
        or unmatched_history["strict_interior_count"]
    ):
        identity_class = CONTRADICTED
        identity_basis = (
            "candidate identity evidence contained a collision, unmatched live "
            "event, or missing required live component"
        )
    elif (
        unmatched_history["boundary_count"]
        or unmatched_history["unknown_scope_count"]
        or identity["missing_historical_identity_components"]
        or identity["historical_unmatched_count"]
    ):
        identity_class = UNRESOLVED
        identity_basis = (
            "boundary-clipped, unknown-scope, or incomplete historical "
            "identity evidence prevents a correspondence claim"
        )
    elif identity["one_to_one_count"]:
        identity_class = OBSERVED_NOT_DOCUMENTED
        identity_basis = "one-to-one candidate correspondence was observed in this sample"
    else:
        identity_class = UNRESOLVED
        identity_basis = "no candidate one-to-one correspondence was observed"

    broad_order = sequence["whole_overlap_order_reproduction"]
    broad_order_class = broad_order["classification"]
    broad_order_basis = broad_order["basis"]

    bucket_results = [
        bucket["observed_order_reproducibility"]["classification"]
        for bucket in collisions["buckets"]
    ]
    if CONTRADICTED in bucket_results:
        collision_order_class = CONTRADICTED
        collision_order_basis = "at least one collision bucket contradicted the available historical ordering evidence"
    elif bucket_results and all(
        result == OBSERVED_NOT_DOCUMENTED for result in bucket_results
    ):
        collision_order_class = OBSERVED_NOT_DOCUMENTED
        collision_order_basis = "every relevant collision bucket reproduced live order with complete historical evidence"
    else:
        collision_order_class = UNRESOLVED
        collision_order_basis = "one or more collision buckets lacked enough consistent evidence to test ordering"

    if (
        record_parity["unambiguous_contradictory_pair_count"]
        or identity["live_unmatched_count"]
        or unmatched_history["strict_interior_count"]
    ):
        state_class = CONTRADICTED
        state_basis = "candidate-matched records contained native field mismatches"
    elif (
        record_parity["ambiguous_candidate_comparison_count"]
        or record_parity["asymmetric_pair_count"]
        or record_parity["missing_required_pair_count"]
        or unmatched_history["boundary_count"]
        or unmatched_history["unknown_scope_count"]
        or identity["historical_unmatched_count"]
        or identity["missing_live_identity_components"]
        or identity["missing_historical_identity_components"]
    ):
        state_class = UNRESOLVED
        state_basis = (
            "ambiguous identity, missing/asymmetric native fields, or "
            "unmatched historical evidence prevents same-state parity"
        )
    elif record_parity["one_to_one_pair_count"]:
        state_class = OBSERVED_NOT_DOCUMENTED
        state_basis = "candidate-matched native records agreed where comparable in this sample"
    else:
        state_class = UNRESOLVED
        state_basis = "no unambiguous candidate pair was available for record-state comparison"
    if (
        corrections["records_with_nonzero_correction_count"]
        or corrections["records_with_ambiguous_correction_count"]
    ):
        state_basis += "; nonzero or ambiguous historical correction state prevents point-in-time equivalence"
        if state_class == OBSERVED_NOT_DOCUMENTED:
            state_class = UNRESOLVED

    return [
        {
            "assumption": _IMPORTANT_ASSUMPTIONS[0],
            "classification": sequence_class,
            "basis": sequence_basis,
        },
        {
            "assumption": _IMPORTANT_ASSUMPTIONS[1],
            "classification": identity_class,
            "basis": identity_basis,
        },
        {
            "assumption": _IMPORTANT_ASSUMPTIONS[2],
            "classification": broad_order_class,
            "basis": broad_order_basis,
        },
        {
            "assumption": _IMPORTANT_ASSUMPTIONS[3],
            "classification": collision_order_class,
            "basis": collision_order_basis,
        },
        {
            "assumption": _IMPORTANT_ASSUMPTIONS[4],
            "classification": state_class,
            "basis": state_basis,
        },
        {
            "assumption": _IMPORTANT_ASSUMPTIONS[5],
            "classification": UNRESOLVED,
            "basis": (
                "a bounded diagnostic cannot install a safe production seam "
                "identity; collisions, corrections, and provider behavior require review"
            ),
        },
    ]


def _sequence_summary(
    indexed_values: Sequence[tuple[int, Any]],
    *,
    index_name: str,
) -> dict[str, Any]:
    present = [(index, value) for index, value in indexed_values if value is not _MISSING]
    missing_indices = [index for index, value in indexed_values if value is _MISSING]
    numeric = [(index, value) for index, value in present if _is_integer(value)]
    noninteger = [
        {index_name: index, "value": _native_description(value)}
        for index, value in present
        if not _is_integer(value)
    ]
    counts = Counter(_typed_token(value) for _, value in present)
    first_values: dict[tuple[str, str], Any] = {}
    for _, value in present:
        first_values.setdefault(_typed_token(value), value)
    duplicates = [
        {
            "value": _native_description(first_values[token]),
            "count": count,
        }
        for token, count in counts.items()
        if count > 1
    ]
    gaps: list[dict[str, Any]] = []
    decreases: list[dict[str, Any]] = []
    for (previous_index, previous), (current_index, current) in zip(
        numeric, numeric[1:]
    ):
        delta = current - previous
        if delta > 1:
            gaps.append(
                {
                    "previous_index": previous_index,
                    "current_index": current_index,
                    "previous_value": previous,
                    "current_value": current,
                    "gap_size": delta - 1,
                }
            )
        elif delta < 0:
            decreases.append(
                {
                    "previous_index": previous_index,
                    "current_index": current_index,
                    "previous_value": previous,
                    "current_value": current,
                    "delta": delta,
                    "reset_like": True,
                }
            )
    complete_integer_evidence = len(numeric) == len(indexed_values)
    return {
        "total_count": len(indexed_values),
        "present_count": len(present),
        "missing_count": len(missing_indices),
        "presence_rate": _proportion(len(present), len(indexed_values)),
        "missing_rate": _proportion(len(missing_indices), len(indexed_values)),
        "missing_indices": missing_indices,
        "noninteger_values": noninteger,
        "complete_integer_evidence": complete_integer_evidence,
        "duplicate_values": duplicates,
        "gap_count": len(gaps),
        "gaps": gaps,
        "decrease_count": len(decreases),
        "decreases": decreases,
        "reset_like_behavior_observed": bool(decreases),
        "numeric_nondecreasing": (
            all(current >= previous for (_, previous), (_, current) in zip(numeric, numeric[1:]))
            if complete_integer_evidence and len(numeric) >= 2
            else None
        ),
        "numeric_strictly_increasing": (
            all(current > previous for (_, previous), (_, current) in zip(numeric, numeric[1:]))
            if complete_integer_evidence and len(numeric) >= 2
            else None
        ),
        "observed_values": [_native_description(value) for _, value in present],
    }


def _numeric_order_diagnostics(
    indexed_values: Sequence[tuple[int, Any]],
    *,
    index_name: str,
) -> dict[str, Any]:
    """Describe numeric order without filling missing values or breaking ties."""

    present = [
        (index, value)
        for index, value in indexed_values
        if value is not _MISSING
    ]
    numeric = [
        (index, value) for index, value in present if _is_integer(value)
    ]
    missing_indices = [
        index for index, value in indexed_values if value is _MISSING
    ]
    noninteger = [
        {index_name: index, "value": _native_description(value)}
        for index, value in present
        if not _is_integer(value)
    ]
    ties: list[dict[str, Any]] = []
    decreases: list[dict[str, Any]] = []
    for (previous_index, previous), (current_index, current) in zip(
        numeric, numeric[1:]
    ):
        if current == previous:
            ties.append(
                {
                    "previous_index": previous_index,
                    "current_index": current_index,
                    "value": current,
                }
            )
        elif current < previous:
            decreases.append(
                {
                    "previous_index": previous_index,
                    "current_index": current_index,
                    "previous_value": previous,
                    "current_value": current,
                    "delta": current - previous,
                }
            )
    complete_numeric_evidence = (
        len(numeric) == len(indexed_values) and bool(indexed_values)
    )
    return {
        "total_count": len(indexed_values),
        "present_integer_count": len(numeric),
        "missing_count": len(missing_indices),
        "missing_indices": missing_indices,
        "noninteger_values": noninteger,
        "tie_count": len(ties),
        "ties": ties,
        "decrease_count": len(decreases),
        "decreases": decreases,
        "numeric_nondecreasing": (
            not decreases if complete_numeric_evidence else None
        ),
        "numeric_strictly_increasing": (
            not decreases and not ties
            if complete_numeric_evidence
            else None
        ),
    }


def _compare_native_fields(
    live_record: Mapping[str, Any],
    live_field: str,
    historical_record: Mapping[str, Any],
    historical_field: str,
    *,
    comparison_kind: str,
) -> dict[str, Any]:
    live_value = live_record.get(live_field, _MISSING)
    historical_value = historical_record.get(historical_field, _MISSING)
    result: str
    mapped_historical_value: Any = None

    if live_value is _MISSING and historical_value is _MISSING:
        result = "MISSING_BOTH"
    elif live_value is _MISSING:
        result = "MISSING_LIVE"
    elif historical_value is _MISSING:
        result = "MISSING_HISTORICAL"
    elif comparison_kind == "nanoseconds_to_milliseconds":
        if _is_integer(live_value) and _is_integer(historical_value):
            mapped_historical_value = historical_value // 1_000_000
            result = (
                "EQUAL"
                if _native_equal(live_value, mapped_historical_value)
                else "MISMATCH"
            )
        else:
            result = "VALUE_AND_REPRESENTATION_MISMATCH"
    elif _native_equal(live_value, historical_value):
        result = "EQUAL"
    elif not _native_type_structure_equal(live_value, historical_value):
        if live_value == historical_value:
            result = "REPRESENTATION_MISMATCH"
        else:
            result = "VALUE_AND_REPRESENTATION_MISMATCH"
    else:
        result = "MISMATCH"

    return {
        "live_field": live_field,
        "historical_field": historical_field,
        "live": _describe_optional(live_value),
        "historical": _describe_optional(historical_value),
        "comparison_kind": comparison_kind,
        "historical_value_mapped_to_live_unit": mapped_historical_value,
        "result": result,
    }


def _live_identity(
    record: Mapping[str, Any],
) -> tuple[Optional[tuple[Any, ...]], dict[str, Any], list[str]]:
    missing = [field for field in _LIVE_IDENTITY_FIELDS if field not in record]
    descriptor = {
        "symbol": _describe_field(record, "sym"),
        "exchange": _describe_field(record, "x"),
        "trf": _describe_field(record, "trfi"),
        "trade_id": _describe_field(record, "i"),
    }
    if missing:
        return None, descriptor, missing
    key = (
        _typed_token(record["sym"]),
        _typed_token(record["x"]),
        _optional_typed_token(record, "trfi"),
        _typed_token(record["i"]),
    )
    return key, descriptor, []


def _historical_identity(
    requested_symbol: str,
    record: Mapping[str, Any],
) -> tuple[Optional[tuple[Any, ...]], dict[str, Any], list[str]]:
    missing = [
        field for field in _HISTORICAL_IDENTITY_FIELDS if field not in record
    ]
    descriptor = {
        "symbol": _native_description(requested_symbol),
        "exchange": _describe_field(record, "exchange"),
        "trf": _describe_field(record, "trf_id"),
        "trade_id": _describe_field(record, "id"),
    }
    if missing:
        return None, descriptor, missing
    key = (
        _typed_token(requested_symbol),
        _typed_token(record["exchange"]),
        _optional_typed_token(record, "trf_id"),
        _typed_token(record["id"]),
    )
    return key, descriptor, []


def _live_order_entry(
    record: Mapping[str, Any], capture_index: int
) -> dict[str, Any]:
    return {
        "capture_index": capture_index,
        "live_q": _describe_field(record, "q"),
        "candidate_identity": _live_identity(record)[1],
    }


def _historical_order_entry(
    requested_symbol: str,
    record: Mapping[str, Any],
    rest_index: int,
) -> dict[str, Any]:
    return {
        "historical_rest_index": rest_index,
        "sip_timestamp": _describe_field(record, "sip_timestamp"),
        "sequence_number": _describe_field(record, "sequence_number"),
        "candidate_identity": _historical_identity(requested_symbol, record)[1],
    }


def _identity_orders_match(
    first: Sequence[Optional[tuple[Any, ...]]],
    second: Sequence[Optional[tuple[Any, ...]]],
) -> Optional[bool]:
    if len(first) != len(second) or not first:
        return None
    if any(value is None for value in first) or any(
        value is None for value in second
    ):
        return None
    return list(first) == list(second)


def _has_duplicate_identity(
    keys: Sequence[Optional[tuple[Any, ...]]],
) -> bool:
    present = [key for key in keys if key is not None]
    return len(set(present)) != len(present)


def _unique_identity_sets_align(
    live_keys: Sequence[Optional[tuple[Any, ...]]],
    historical_keys: Sequence[Optional[tuple[Any, ...]]],
) -> bool:
    if not live_keys or len(live_keys) != len(historical_keys):
        return False
    if any(key is None for key in live_keys) or any(
        key is None for key in historical_keys
    ):
        return False
    if _has_duplicate_identity(live_keys) or _has_duplicate_identity(
        historical_keys
    ):
        return False
    return set(live_keys) == set(historical_keys)


def _indexed_value_ties(
    items: Sequence[tuple[int, Mapping[str, Any]]],
    *,
    field: str,
    index_label: str,
) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str], list[int]] = defaultdict(list)
    values: dict[tuple[str, str], Any] = {}
    for index, record in items:
        value = record.get(field, _MISSING)
        if value is _MISSING:
            continue
        token = _typed_token(value)
        groups[token].append(index)
        values.setdefault(token, value)
    return [
        {
            "value": _native_description(values[token]),
            index_label: indices,
        }
        for token, indices in groups.items()
        if len(indices) > 1
    ]


def _sequence_values_match_by_identity(
    requested_symbol: str,
    live_items: Sequence[tuple[int, Mapping[str, Any]]],
    historical_items: Sequence[tuple[int, Mapping[str, Any]]],
) -> Optional[bool]:
    live_by_key: dict[tuple[Any, ...], Mapping[str, Any]] = {}
    historical_by_key: dict[tuple[Any, ...], Mapping[str, Any]] = {}
    live_keys = [_live_identity(record)[0] for _, record in live_items]
    historical_keys = [
        _historical_identity(requested_symbol, record)[0]
        for _, record in historical_items
    ]
    if not _unique_identity_sets_align(live_keys, historical_keys):
        return None
    for _, record in live_items:
        key = _live_identity(record)[0]
        assert key is not None
        live_by_key[key] = record
    for _, record in historical_items:
        key = _historical_identity(requested_symbol, record)[0]
        assert key is not None
        historical_by_key[key] = record
    for key, live_record in live_by_key.items():
        historical_record = historical_by_key[key]
        live_sequence = live_record.get("q", _MISSING)
        historical_sequence = historical_record.get(
            "sequence_number", _MISSING
        )
        if not _is_integer(live_sequence) or not _is_integer(
            historical_sequence
        ):
            return None
        if not _native_equal(live_sequence, historical_sequence):
            return False
    return True


def _analyze_whole_overlap_order(
    requested_symbol: str,
    live: Sequence[tuple[int, Mapping[str, Any]]],
    history: Sequence[tuple[int, Mapping[str, Any]]],
) -> dict[str, Any]:
    live_keys = [_live_identity(record)[0] for _, record in live]
    historical_keys_in_rest_order = [
        _historical_identity(requested_symbol, record)[0]
        for _, record in history
    ]
    identity_sets_align = _unique_identity_sets_align(
        live_keys, historical_keys_in_rest_order
    )
    duplicate_identities = {
        "live": _has_duplicate_identity(live_keys),
        "historical": _has_duplicate_identity(
            historical_keys_in_rest_order
        ),
    }
    sip_ties = _indexed_value_ties(
        history,
        field="sip_timestamp",
        index_label="historical_rest_indices",
    )
    historical_sequence_ties = _indexed_value_ties(
        history,
        field="sequence_number",
        index_label="historical_rest_indices",
    )
    live_sequence_ties = _indexed_value_ties(
        live,
        field="q",
        index_label="live_capture_indices",
    )
    all_sip_available = all(
        _is_integer(record.get("sip_timestamp", _MISSING))
        for _, record in history
    )
    all_sequence_available = all(
        _is_integer(record.get("sequence_number", _MISSING))
        for _, record in history
    ) and all(
        _is_integer(record.get("q", _MISSING)) for _, record in live
    )
    sequence_value_parity = _sequence_values_match_by_identity(
        requested_symbol, live, history
    )

    sip_matches: Optional[bool] = None
    if identity_sets_align and all_sip_available and not sip_ties:
        sip_order = sorted(history, key=lambda item: item[1]["sip_timestamp"])
        sip_keys = [
            _historical_identity(requested_symbol, record)[0]
            for _, record in sip_order
        ]
        sip_matches = _identity_orders_match(live_keys, sip_keys)

    sequence_matches: Optional[bool] = None
    if (
        identity_sets_align
        and all_sequence_available
        and not historical_sequence_ties
        and not live_sequence_ties
        and sequence_value_parity is True
    ):
        sequence_order = sorted(
            history, key=lambda item: item[1]["sequence_number"]
        )
        sequence_keys = [
            _historical_identity(requested_symbol, record)[0]
            for _, record in sequence_order
        ]
        sequence_matches = _identity_orders_match(live_keys, sequence_keys)

    ambiguity_reasons: list[str] = []
    if not identity_sets_align:
        ambiguity_reasons.append(
            "whole-overlap candidate identities were missing, duplicated, or unequal"
        )
    if not all_sip_available:
        ambiguity_reasons.append(
            "historical SIP nanosecond evidence was missing or noninteger"
        )
    if sip_ties:
        ambiguity_reasons.append(
            "historical SIP nanosecond order contained ties"
        )
    if not all_sequence_available:
        ambiguity_reasons.append(
            "live q or historical sequence evidence was missing/noninteger"
        )
    if historical_sequence_ties or live_sequence_ties:
        ambiguity_reasons.append(
            "live or historical sequence evidence contained ties"
        )
    if sequence_value_parity is False:
        ambiguity_reasons.append(
            "live q contradicted historical sequence_number by unique identity"
        )

    classification, basis = _classify_complete_order_evidence(
        sip_matches, sequence_matches
    )
    return {
        "live_event_count": len(live),
        "historical_event_count": len(history),
        "identity_sets_align_uniquely": identity_sets_align,
        "duplicate_candidate_identities": duplicate_identities,
        "sip_nanosecond_ties": sip_ties,
        "historical_sequence_ties": historical_sequence_ties,
        "live_q_ties": live_sequence_ties,
        "sequence_value_parity_complete": sequence_value_parity,
        "sip_nanosecond_order_matches_live": sip_matches,
        "historical_sequence_order_matches_live": sequence_matches,
        "ambiguity_reasons": ambiguity_reasons,
        "classification": classification,
        "basis": basis,
        "rest_index_used_as_order_evidence": False,
    }


def _classify_complete_order_evidence(
    sip_matches: Optional[bool],
    sequence_matches: Optional[bool],
) -> tuple[str, str]:
    if sip_matches is True and sequence_matches is True:
        return (
            OBSERVED_NOT_DOCUMENTED,
            "complete unique SIP and sequence evidence reproduced observed live order",
        )
    if sip_matches is False and sequence_matches is False:
        return (
            CONTRADICTED,
            "both complete historical ordering signals contradicted observed live order",
        )
    if (sip_matches is False and sequence_matches is None) or (
        sequence_matches is False and sip_matches is None
    ):
        return (
            CONTRADICTED,
            "an assessable historical ordering signal contradicted observed live order",
        )
    if sip_matches is False or sequence_matches is False:
        return (
            UNRESOLVED,
            "historical SIP and sequence ordering signals disagreed",
        )
    return (
        UNRESOLVED,
        "complete unique SIP and sequence evidence was not available",
    )


def _classify_bucket_order(
    sip_matches: Optional[bool],
    sequence_matches: Optional[bool],
) -> tuple[str, str]:
    return _classify_complete_order_evidence(sip_matches, sequence_matches)


def _historical_window(
    history: Sequence[tuple[int, Mapping[str, Any]]],
) -> Optional[dict[str, int]]:
    values = [
        record["sip_timestamp"] // 1_000_000
        for _, record in history
        if _is_integer(record.get("sip_timestamp", _MISSING))
    ]
    if not values:
        return None
    return {"sip_start_ms": min(values), "sip_end_ms": max(values)}


def _assess_historical_coverage(
    records: Sequence[Mapping[str, Any]],
    *,
    sip_start_ms: int,
    sip_end_ms: int,
    pagination_exhausted: bool,
) -> dict[str, Any]:
    values = [
        record["sip_timestamp"] // 1_000_000
        for record in records
        if _is_integer(record.get("sip_timestamp", _MISSING))
    ]
    observed_window = (
        {"sip_start_ms": min(values), "sip_end_ms": max(values)}
        if values
        else None
    )
    if not pagination_exhausted:
        return {
            "available": False,
            "reason": "historical pagination page bound was reached before the window query was exhausted",
            "observed_window": observed_window,
        }
    if not values:
        return {
            "available": False,
            "reason": "the historical endpoint returned no integer SIP timestamps for the captured window",
            "observed_window": None,
        }
    if min(values) > sip_start_ms or max(values) < sip_end_ms:
        return {
            "available": False,
            "reason": "historical temporal coverage did not span both captured SIP-millisecond boundaries",
            "observed_window": observed_window,
        }
    return {
        "available": True,
        "reason": "historical REST returned records spanning the captured SIP-millisecond window",
        "observed_window": observed_window,
    }


def _historical_page_results(
    payload: Mapping[str, Any],
) -> Sequence[Mapping[str, Any]]:
    results = payload.get("results", ())
    if results is None:
        return ()
    if (
        isinstance(results, (str, bytes))
        or not isinstance(results, Sequence)
        or not all(isinstance(result, Mapping) for result in results)
    ):
        raise SeamProbeError(
            "Massive historical results must be a sequence of mappings"
        )
    return results


def _historical_next_cursor(payload: Mapping[str, Any]) -> Optional[str]:
    cursor = payload.get("cursor")
    if isinstance(cursor, str) and cursor.strip():
        return cursor.strip()
    next_url = payload.get("next_url")
    if not isinstance(next_url, str) or not next_url.strip():
        return None
    values = parse_qs(urlsplit(next_url).query).get("cursor")
    if not values or not values[0].strip():
        raise SeamProbeError(
            "Massive historical next_url did not contain a cursor"
        )
    return values[0].strip()


def _require_output_path_available(path: Path, label: str) -> None:
    if path.exists():
        raise SeamProbeError(
            f"refusing to overwrite existing {label}: {path}"
        )


def _safe_feed_display(value: Any) -> str:
    """Display a configured endpoint without credentials or URL parameters."""

    if not isinstance(value, str) or not value.strip():
        return "Massive WebSocket"
    try:
        parsed = urlsplit(value.strip())
        if not parsed.scheme or parsed.hostname is None:
            return "Massive WebSocket"
        hostname = parsed.hostname
        if ":" in hostname and not hostname.startswith("["):
            hostname = f"[{hostname}]"
        try:
            port = parsed.port
        except ValueError:
            return "Massive WebSocket"
        netloc = hostname if port is None else f"{hostname}:{port}"
        sanitized = urlunsplit(
            (parsed.scheme, netloc, parsed.path, "", "")
        )
        return _redact_runtime_secret(sanitized)
    except (TypeError, ValueError):
        return "Massive WebSocket"


def _write_json_exclusive(
    path: str | Path,
    value: Mapping[str, Any],
    label: str,
) -> None:
    output_path = Path(path)
    serialized = _json_text(value, label)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    created_by_this_call = False
    try:
        with output_path.open("x", encoding="utf-8", newline="\n") as handle:
            created_by_this_call = True
            handle.write(serialized)
            handle.write("\n")
    except FileExistsError as exc:
        raise SeamProbeError(
            f"refusing to overwrite existing {label}: {output_path}"
        ) from exc
    except BaseException:
        if created_by_this_call:
            try:
                output_path.unlink()
            except OSError as cleanup_error:
                raise SeamProbeError(
                    f"{label} write did not complete and the incomplete "
                    f"file could not be removed: {output_path}"
                ) from cleanup_error
        raise


def _json_text(value: Mapping[str, Any], label: str) -> str:
    try:
        return json.dumps(
            value,
            indent=2,
            sort_keys=True,
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise SeamProbeError(f"{label} is not valid strict JSON: {exc}") from exc


def _ensure_json_serializable(value: Mapping[str, Any], label: str) -> None:
    _json_text(value, label)


def _describe_optional(value: Any) -> dict[str, Any]:
    if value is _MISSING:
        return {"present": False}
    description = _native_description(value)
    description["present"] = True
    return description


def _describe_field(record: Mapping[str, Any], field: str) -> dict[str, Any]:
    return _describe_optional(record.get(field, _MISSING))


def _native_description(value: Any) -> dict[str, Any]:
    return {
        "type": _native_type_name(value),
        "type_signature": _native_type_signature(value),
        "value": deepcopy(value),
    }


def _native_type_name(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, tuple):
        return "tuple"
    if isinstance(value, Mapping):
        return "object"
    return type(value).__name__


def _typed_token(value: Any) -> tuple[str, str]:
    try:
        representation = json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError):
        representation = repr(value)
    return _native_type_name(value), representation


def _optional_typed_token(
    record: Mapping[str, Any], field: str
) -> tuple[str, ...]:
    if field not in record:
        return ("missing",)
    native_type, representation = _typed_token(record[field])
    return "present", native_type, representation


def _native_equal(first: Any, second: Any) -> bool:
    if type(first) is not type(second):
        return False
    if isinstance(first, Mapping):
        if len(first) != len(second) or set(first) != set(second):
            return False
        return all(_native_equal(first[key], second[key]) for key in first)
    if isinstance(first, (list, tuple)):
        return len(first) == len(second) and all(
            _native_equal(left, right)
            for left, right in zip(first, second)
        )
    return first == second


def _native_type_structure_equal(first: Any, second: Any) -> bool:
    if type(first) is not type(second):
        return False
    if isinstance(first, Mapping):
        if len(first) != len(second) or set(first) != set(second):
            return False
        return all(
            _native_type_structure_equal(first[key], second[key])
            for key in first
        )
    if isinstance(first, (list, tuple)):
        return len(first) == len(second) and all(
            _native_type_structure_equal(left, right)
            for left, right in zip(first, second)
        )
    return True


def _native_type_signature(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {
            "container": _native_type_name(value),
            "fields": {
                str(key): _native_type_signature(field_value)
                for key, field_value in value.items()
            },
        }
    if isinstance(value, (list, tuple)):
        return {
            "container": _native_type_name(value),
            "items": [_native_type_signature(item) for item in value],
        }
    return _native_type_name(value)


def _is_integer(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_positive_integer(value: Any) -> bool:
    return _is_integer(value) and value > 0


def _is_positive_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
        and float(value) > 0.0
    )


def _proportion(numerator: int, denominator: int) -> Optional[float]:
    return numerator / denominator if denominator else None


def _require_nonempty_string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise SeamProbeError(f"{label} must be a non-empty string")
    return value


def _utc_now_text() -> str:
    return datetime.now(timezone.utc).isoformat()


def _load_existing_runtime_environment() -> None:
    # Reuse the project's existing parser; it reads values into the process but
    # neither this tool nor the parser prints or persists their contents.
    from tools.harness import load_project_env

    load_project_env(PROJECT_ROOT)


def _redact_runtime_secret(message: str) -> str:
    secret = os.environ.get(POLYGON_API_KEY_ENV_VAR)
    if secret:
        return message.replace(secret, "<redacted>")
    return message


if __name__ == "__main__":
    raise SystemExit(main())
