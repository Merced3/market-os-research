"""Read-only independent verifier for persisted Phase 5 M1B evidence.

This module deliberately uses only the Python standard library.  It doesn't
import the primary M1B probe or any project analysis, matching, ordering, or
classification helper.  It verifies arithmetic over evidence already present
in a capture artifact and comparison report; it cannot authenticate how the
historical evidence was retrieved.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import sys
from typing import Any, Mapping, Optional, Sequence


CAPTURE_SCHEMA = "market_os.m1b.massive_live_capture"
REPORT_SCHEMA = "market_os.m1b.massive_seam_comparison"
SCHEMA_VERSION = 1
PROVIDER = "massive_polygon"

VERIFIED = "REPORT CONSISTENCY: VERIFIED"
DISAGREEMENT = "REPORT CONSISTENCY: DISAGREEMENT DETECTED"

_MISSING = object()
_LIVE_REQUIRED_IDENTITY = ("sym", "x", "i")
_HISTORICAL_REQUIRED_IDENTITY = ("exchange", "id")
_FIELD_SPECS = (
    ("price", "p", "price", "native"),
    ("size", "s", "size", "native"),
    ("decimal_size", "ds", "decimal_size", "native"),
    ("conditions", "c", "conditions", "native"),
    ("exchange", "x", "exchange", "native"),
    ("trf", "trfi", "trf_id", "native"),
    ("tape", "z", "tape", "native"),
    ("sip_timestamp", "t", "sip_timestamp", "ns_to_ms"),
    ("participant_timestamp", "pt", "participant_timestamp", "ns_to_ms"),
    ("trf_timestamp", "trft", "trf_timestamp", "ns_to_ms"),
    ("sequence", "q", "sequence_number", "native"),
    ("trade_id", "i", "id", "native"),
)
_MISMATCH_STATUSES = {
    "MISMATCH",
    "REPRESENTATION_MISMATCH",
    "VALUE_AND_REPRESENTATION_MISMATCH",
}
_REQUIRED_STATE_PARITY_FIELDS = {
    "price", "size", "exchange", "sip_timestamp", "trade_id",
}


class VerificationError(RuntimeError):
    """Raised when an input cannot be structurally verified."""


def verify_files(
    capture_path: str | Path,
    report_path: str | Path,
) -> dict[str, Any]:
    """Read two JSON artifacts without changing either and verify their facts."""

    capture = _load_json_object(capture_path, "capture artifact")
    report = _load_json_object(report_path, "comparison report")
    return verify_artifacts(capture, report)


def verify_artifacts(
    capture: Mapping[str, Any],
    report: Mapping[str, Any],
) -> dict[str, Any]:
    """Independently recompute factual invariants and cross-check the report."""

    if not isinstance(capture, Mapping):
        raise VerificationError("capture artifact must be a JSON object")
    if not isinstance(report, Mapping):
        raise VerificationError("comparison report must be a JSON object")

    capture_facts, live = _capture_integrity(capture, report)
    historical_facts, history = _historical_evidence(report)
    identity_facts, candidate_pairs, one_to_one_pairs = _candidate_identity(
        capture_facts["symbol"], live, history, capture_facts["computed_market_time_window"])
    ordering_facts = _same_millisecond_ordering(
        capture_facts["symbol"], live, history, capture_facts["computed_market_time_window"])

    result = {
        "capture_integrity": capture_facts,
        "historical_evidence": historical_facts,
        "candidate_identity": identity_facts,
        "sequence_correspondence": _sequence_correspondence(candidate_pairs),
        "sip_timestamp_correspondence": _sip_correspondence(candidate_pairs),
        "same_millisecond_ordering": ordering_facts,
        "record_mismatches": _record_mismatches(candidate_pairs),
        "corrections": _corrections(history),
        "successful_match_sample": _successful_match_sample(one_to_one_pairs, limit=3),
    }
    result["report_cross_check"] = _cross_check_report(result, capture, report)
    return result


def render_verification(result: Mapping[str, Any]) -> str:
    """Render deterministic aggregate facts plus exact human-auditable witnesses."""

    capture, historical, identity, sequence = (
        result[name] for name in ("capture_integrity", "historical_evidence",
                                  "candidate_identity", "sequence_correspondence")
    )
    sip, ordering, records, corrections = (
        result[name] for name in ("sip_timestamp_correspondence",
                                  "same_millisecond_ordering", "record_mismatches", "corrections")
    )
    cross_check = result["report_cross_check"]

    unmatched = identity["historical_unmatched_evidence"]
    sections = (
        ("Capture integrity", (
            ("declared event_count", capture["declared_event_count"]),
            ("actual event-list length", capture["actual_event_count"]),
            ("contiguous capture_index", _yes_no(capture["indices_contiguous"])),
            ("schema consistency", _yes_no(capture["schema_consistent"])),
            ("provider consistency", _yes_no(capture["provider_consistent"])),
            ("symbol consistency", _yes_no(capture["symbol_consistent"])),
            ("market-time-window consistency", _yes_no(capture["market_time_window_consistent"])),
        )),
        ("Historical evidence", (("overlap records", historical["overlap_record_count"]),)),
        ("Candidate identity", (
            ("one-to-one groups", identity["one_to_one_count"]),
            ("one-to-many groups", identity["one_to_many_count"]),
            ("many-to-one groups", identity["many_to_one_count"]),
            ("many-to-many groups", identity["many_to_many_count"]),
            ("unmatched live records", identity["live_unmatched_count"]),
            ("unmatched historical records", identity["historical_unmatched_count"]),
            ("boundary unmatched historical records", unmatched["boundary_count"]),
            ("strict-interior unmatched historical records", unmatched["strict_interior_count"]),
        )),
        ("Sequence correspondence (unambiguous one-to-one)", (
            ("equal", sequence["equal_count"]),
            ("contradiction", sequence["contradiction_count"]),
            ("missing live", sequence["missing_live_count"]),
            ("missing historical", sequence["missing_historical_count"]),
            ("missing both", sequence["missing_both_count"]),
        )),
        ("SIP timestamp correspondence (all candidate comparisons)", (
            ("equal", sip["equal_count"]),
            ("mismatch", sip["mismatch_count"]),
            ("missing/unavailable", sip["missing_count"]),
        )),
        ("Same-millisecond ordering (live collision buckets)", (
            ("reproduced", ordering["reproduced_count"]),
            ("contradicted", ordering["contradicted_count"]),
            ("boundary-clipped/incomplete", ordering["boundary_clipped_incomplete_count"]),
            ("otherwise unresolved", ordering["unresolved_count"]),
        )),
        ("Record parity", (
            ("field mismatches", records["mismatch_count"]),
            ("contradictory candidate pairs", records["contradictory_pair_count"]),
        )),
        ("Corrections", (
            ("records with correction field", corrections["records_with_correction_field_count"]),
            ("records with nonzero correction", corrections["records_with_nonzero_correction_count"]),
        )),
    )
    lines = ["M1B INDEPENDENT REPORT VERIFIER"]
    for title, facts in sections:
        lines.extend(("", title + ":"))
        lines.extend(f"  {label}: {value}" for label, value in facts)

    _render_samples(lines, result["successful_match_sample"])
    _render_witnesses(lines, result)
    lines.extend(("", cross_check["status"]))
    if cross_check["disagreements"]:
        lines.append("Report disagreements:")
        for disagreement in cross_check["disagreements"]:
            lines.extend((f"  report field/path: {disagreement['path']}",
                          "    saved value: " + _display(disagreement["saved"]),
                          "    independently calculated value: "
                          + _display(disagreement["calculated"])))
            if disagreement.get("witness") is not None:
                lines.append("    witness: " + _display(disagreement["witness"]))
    lines.append("Scope note: this verifies arithmetic over persisted overlap evidence; "
                 "it does not authenticate REST retrieval completeness or decide whether M1B passes.")
    return "\n".join(lines) + "\n"


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Independently verify factual M1B capture/report calculations "
            "without changing either artifact."
        )
    )
    parser.add_argument("capture_artifact", type=Path)
    parser.add_argument("comparison_report", type=Path)
    args = parser.parse_args(argv)
    try:
        result = verify_files(args.capture_artifact, args.comparison_report)
    except (OSError, json.JSONDecodeError, VerificationError) as exc:
        print(f"M1B verifier error: {exc}", file=sys.stderr)
        return 2
    print(render_verification(result), end="")
    return 0 if result["report_cross_check"]["verified"] else 1


def _load_json_object(path: str | Path, label: str) -> dict[str, Any]:
    input_path = Path(path)
    with input_path.open("r", encoding="utf-8") as handle:
        value = json.load(handle)
    if not isinstance(value, dict):
        raise VerificationError(f"{label} must contain a JSON object: {input_path}")
    return value


def _capture_integrity(
    capture: Mapping[str, Any],
    report: Mapping[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    events = capture.get("events")
    if not isinstance(events, list):
        raise VerificationError("capture events must be a JSON array")
    symbol = capture.get("symbol")
    if not isinstance(symbol, str) or not symbol:
        raise VerificationError("capture symbol must be a non-empty string")

    live: list[dict[str, Any]] = []
    indices: list[Any] = []
    timestamps: list[int] = []
    errors: list[dict[str, Any]] = []
    for position, event in enumerate(events):
        if not isinstance(event, Mapping):
            raise VerificationError(f"capture event {position} must be an object")
        record = event.get("provider_record")
        if not isinstance(record, Mapping):
            raise VerificationError(f"capture event {position} provider_record must be an object")
        capture_index = event.get("capture_index", _MISSING)
        indices.append(capture_index)
        if not _is_integer(record.get("t", _MISSING)):
            raise VerificationError(f"capture event {position} live t must be an integer")
        timestamps.append(record["t"])
        if not _native_equal(record.get("sym", _MISSING), symbol):
            errors.append({"path": f"capture.events[{position}].provider_record.sym",
                           "expected": symbol,
                           "observed": _materialize(record.get("sym", _MISSING))})
        live.append({"position": position, "capture_index": capture_index, "record": dict(record)})

    computed_window = ({"sip_start_ms": min(timestamps), "sip_end_ms": max(timestamps)}
                       if timestamps else None)
    declared_count = capture.get("event_count", _MISSING)
    contiguous = all(_is_integer(value) and value == expected for expected, value in enumerate(indices))
    schema_consistent = (
        _native_equal(capture.get("schema", _MISSING), CAPTURE_SCHEMA)
        and _native_equal(capture.get("version", _MISSING), SCHEMA_VERSION)
        and _native_equal(report.get("schema", _MISSING), REPORT_SCHEMA)
        and _native_equal(report.get("version", _MISSING), SCHEMA_VERSION)
    )
    provider_consistent = (
        _native_equal(capture.get("provider", _MISSING), PROVIDER)
        and _native_equal(report.get("provider", _MISSING), PROVIDER)
        and _native_equal(capture.get("provider", _MISSING), report.get("provider", _MISSING))
    )
    symbol_consistent = not errors and _native_equal(report.get("symbol", _MISSING), symbol)
    window_consistent = _native_equal(capture.get("market_time_window", _MISSING), computed_window)
    return {
        "declared_event_count": declared_count,
        "actual_event_count": len(events),
        "indices_contiguous": contiguous,
        "schema_consistent": schema_consistent,
        "provider_consistent": provider_consistent,
        "symbol_consistent": symbol_consistent,
        "market_time_window_consistent": window_consistent,
        "computed_market_time_window": computed_window,
        "symbol": symbol,
        "errors": errors,
    }, live


def _historical_evidence(
    report: Mapping[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    evidence = report.get("historical_overlap_evidence")
    if not isinstance(evidence, list):
        raise VerificationError("comparison report historical_overlap_evidence must be a JSON array")
    history: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    seen_indices: set[tuple[Any, ...]] = set()
    for position, entry in enumerate(evidence):
        if not isinstance(entry, Mapping):
            raise VerificationError(f"historical evidence entry {position} must be an object")
        record = entry.get("provider_record")
        if not isinstance(record, Mapping):
            raise VerificationError(f"historical evidence entry {position} provider_record must be an object")
        rest_index = entry.get("historical_rest_index", _MISSING)
        token = _typed_token(rest_index)
        if token in seen_indices:
            errors.append({
                "path": f"historical_overlap_evidence[{position}].historical_rest_index",
                "error": "duplicate historical_rest_index", "value": _materialize(rest_index),
            })
        seen_indices.add(token)
        history.append({"position": position, "historical_rest_index": rest_index, "record": dict(record)})
    sip_values = [entry["record"]["sip_timestamp"] // 1_000_000 for entry in history
                  if _is_integer(entry["record"].get("sip_timestamp", _MISSING))]
    return {
        "overlap_record_count": len(history),
        "observed_overlap_window": (
            {"sip_start_ms": min(sip_values), "sip_end_ms": max(sip_values)}
            if sip_values else None
        ),
        "errors": errors,
    }, history


def _candidate_identity(
    requested_symbol: str,
    live: Sequence[dict[str, Any]],
    history: Sequence[dict[str, Any]],
    window: Optional[Mapping[str, int]],
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    live_groups: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    history_groups: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    descriptors: dict[tuple[Any, ...], dict[str, Any]] = {}
    missing_live: list[dict[str, Any]] = []
    missing_history: list[dict[str, Any]] = []

    for entry in live:
        key, descriptor, missing = _live_identity(entry["record"])
        if key is None:
            missing_live.append({"capture_index": _materialize(entry["capture_index"]),
                                 "missing_required_fields": missing})
            continue
        live_groups[key].append(entry)
        descriptors[key] = descriptor
    for entry in history:
        key, descriptor, missing = _historical_identity(requested_symbol, entry["record"])
        if key is None:
            missing_history.append({"rest_index": _materialize(entry["historical_rest_index"]),
                                    "missing_required_fields": missing})
            continue
        history_groups[key].append(entry)
        descriptors.setdefault(key, descriptor)

    matched_keys = [key for key in live_groups if key in history_groups]
    matched_groups: list[dict[str, Any]] = []
    candidate_pairs: list[dict[str, Any]] = []
    relationship_counts: Counter[str] = Counter()
    for key in matched_keys:
        live_entries = live_groups[key]
        history_entries = history_groups[key]
        relationship = _relationship(len(live_entries), len(history_entries))
        relationship_counts[relationship] += 1
        group = {
            "candidate_identity": descriptors[key],
            "relationship": relationship,
            "live_capture_indices": [_materialize(e["capture_index"]) for e in live_entries],
            "historical_rest_indices": [_materialize(e["historical_rest_index"])
                                         for e in history_entries],
            "candidate_comparison_count": len(live_entries) * len(history_entries),
        }
        matched_groups.append(group)
        pairs = [{"live": live_entry, "historical": history_entry,
                  "relationship": relationship, "candidate_identity": descriptors[key]}
                 for live_entry in live_entries for history_entry in history_entries]
        candidate_pairs.extend(pairs)

    unmatched_live = [
        entry
        for key, entries in live_groups.items()
        if key not in history_groups
        for entry in entries
    ]
    unmatched_history = [
        entry
        for key, entries in history_groups.items()
        if key not in live_groups
        for entry in entries
    ]
    live_times = [entry["record"]["t"] for entry in live]
    nondecreasing = all(left <= right for left, right in zip(live_times, live_times[1:]))
    boundary: list[dict[str, Any]] = []
    strict_interior: list[dict[str, Any]] = []
    unknown_scope: list[dict[str, Any]] = []
    for entry in unmatched_history:
        witness = _historical_unmatched_witness(requested_symbol, entry)
        sip_timestamp = entry["record"].get("sip_timestamp", _MISSING)
        if not _is_integer(sip_timestamp) or window is None:
            unknown_scope.append(witness)
            continue
        sip_ms = sip_timestamp // 1_000_000
        witness["sip_millisecond"] = sip_ms
        start = window["sip_start_ms"]
        end = window["sip_end_ms"]
        if sip_ms in {start, end}:
            boundary.append(witness)
        elif nondecreasing and start < sip_ms < end:
            strict_interior.append(witness)
        else:
            unknown_scope.append(witness)

    facts = {
        "candidate_exact_key_group_count": len(matched_keys),
        "candidate_pair_count": sum(
            min(len(live_groups[key]), len(history_groups[key]))
            for key in matched_keys
        ),
        "one_to_one_count": relationship_counts["one_to_one"],
        "one_to_many_count": relationship_counts["one_to_many"],
        "many_to_one_count": relationship_counts["many_to_one"],
        "many_to_many_count": relationship_counts["many_to_many"],
        "live_unmatched_count": len(unmatched_live),
        "historical_unmatched_count": len(unmatched_history),
        "historical_unmatched_evidence": {
            "boundary_count": len(boundary),
            "boundary_records": boundary,
            "strict_interior_count": len(strict_interior),
            "strict_interior_records": strict_interior,
            "unknown_scope_count": len(unknown_scope),
            "unknown_scope_records": unknown_scope,
            "strict_interior_gate_open": nondecreasing,
        },
        "missing_live_identity_components": missing_live,
        "missing_historical_identity_components": missing_history,
        "optional_trf_presence": {
            "live_present_count": sum("trfi" in entry["record"] for entry in live),
            "live_missing_count": sum("trfi" not in entry["record"] for entry in live),
            "historical_present_count": sum(
                "trf_id" in entry["record"] for entry in history
            ),
            "historical_missing_count": sum(
                "trf_id" not in entry["record"] for entry in history
            ),
        },
        "matched_groups": matched_groups,
        "unmatched_live_records": [_live_entry_witness(entry) for entry in unmatched_live],
        "unmatched_historical_records": boundary + strict_interior + unknown_scope,
    }
    return facts, candidate_pairs, [pair for pair in candidate_pairs
                                    if pair["relationship"] == "one_to_one"]


def _live_identity(
    record: Mapping[str, Any],
) -> tuple[Optional[tuple[Any, ...]], dict[str, Any], list[str]]:
    missing = [field for field in _LIVE_REQUIRED_IDENTITY if field not in record]
    descriptor = {
        "symbol": _field_snapshot(record, "sym"),
        "exchange": _field_snapshot(record, "x"),
        "trf": _field_snapshot(record, "trfi"),
        "trade_id": _field_snapshot(record, "i"),
    }
    if missing:
        return None, descriptor, missing
    key = (
        _typed_token(record["sym"]),
        _typed_token(record["x"]),
        _optional_token(record, "trfi"),
        _typed_token(record["i"]),
    )
    return key, descriptor, []


def _historical_identity(
    requested_symbol: str,
    record: Mapping[str, Any],
) -> tuple[Optional[tuple[Any, ...]], dict[str, Any], list[str]]:
    missing = [
        field for field in _HISTORICAL_REQUIRED_IDENTITY if field not in record
    ]
    descriptor = {
        "symbol": _snapshot(requested_symbol),
        "exchange": _field_snapshot(record, "exchange"),
        "trf": _field_snapshot(record, "trf_id"),
        "trade_id": _field_snapshot(record, "id"),
    }
    if missing:
        return None, descriptor, missing
    key = (
        _typed_token(requested_symbol),
        _typed_token(record["exchange"]),
        _optional_token(record, "trf_id"),
        _typed_token(record["id"]),
    )
    return key, descriptor, []


def _sequence_correspondence(
    candidate_pairs: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    all_comparisons = [_sequence_comparison(pair) for pair in candidate_pairs]
    all_counts = Counter(item["result"] for item in all_comparisons)
    one_to_one_comparisons = [item for item in all_comparisons
                              if item["identity_relationship"] == "one_to_one"]
    one_to_one_counts = Counter(item["result"] for item in one_to_one_comparisons)
    missing_comparisons = [item for item in one_to_one_comparisons if item["result"] == "MISSING"]
    contradiction_witnesses = [item for item in one_to_one_comparisons
                               if item["result"] == "CONTRADICTION"]
    return {
        "comparison_count": len(one_to_one_comparisons),
        "equal_count": one_to_one_counts["EQUAL"],
        "contradiction_count": one_to_one_counts["CONTRADICTION"],
        "missing_count": one_to_one_counts["MISSING"],
        "missing_live_count": sum(not item["live_q"]["present"] for item in missing_comparisons),
        "missing_historical_count": sum(not item["historical_sequence_number"]["present"]
                                        for item in missing_comparisons),
        "missing_both_count": sum(not item["live_q"]["present"]
                                  and not item["historical_sequence_number"]["present"]
                                  for item in missing_comparisons),
        "contradiction_witnesses": contradiction_witnesses,
        "all_candidate_comparisons": {
            "comparison_count": len(all_comparisons),
            "equal_count": all_counts["EQUAL"],
            "contradiction_count": all_counts["CONTRADICTION"],
            "missing_count": all_counts["MISSING"],
            "ambiguous_candidate_comparison_count": sum(
                item["identity_relationship"] != "one_to_one"
                for item in all_comparisons
            ),
        },
    }


def _sequence_comparison(pair: Mapping[str, Any]) -> dict[str, Any]:
    live_entry = pair["live"]
    historical_entry = pair["historical"]
    live_record = live_entry["record"]
    historical_record = historical_entry["record"]
    live_present = "q" in live_record
    historical_present = "sequence_number" in historical_record
    if not live_present or not historical_present:
        result = "MISSING"
    elif _native_equal(live_record["q"], historical_record["sequence_number"]):
        result = "EQUAL"
    else:
        result = "CONTRADICTION"
    return {
        "capture_index": _materialize(live_entry["capture_index"]),
        "historical_rest_index": _materialize(historical_entry["historical_rest_index"]),
        "identity_relationship": pair["relationship"],
        "live_q": _field_snapshot(live_record, "q"),
        "historical_sequence_number": _field_snapshot(historical_record, "sequence_number"),
        "result": result,
    }


def _sip_correspondence(
    candidate_pairs: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    counts: Counter[str] = Counter()
    mismatches: list[dict[str, Any]] = []
    for pair in candidate_pairs:
        live_entry = pair["live"]
        historical_entry = pair["historical"]
        live_record = live_entry["record"]
        historical_record = historical_entry["record"]
        live_value = live_record.get("t", _MISSING)
        historical_value = historical_record.get("sip_timestamp", _MISSING)
        mapped_value: Optional[int] = None
        if not _is_integer(live_value) or not _is_integer(historical_value):
            status = "MISSING"
        else:
            mapped_value = historical_value // 1_000_000
            status = "EQUAL" if live_value == mapped_value else "MISMATCH"
        counts[status] += 1
        if status == "MISMATCH":
            mismatches.append({
                "capture_index": _materialize(live_entry["capture_index"]),
                "historical_rest_index": _materialize(historical_entry["historical_rest_index"]),
                "identity_relationship": pair["relationship"],
                "live_t": _field_snapshot(live_record, "t"),
                "historical_sip_timestamp": _field_snapshot(historical_record, "sip_timestamp"),
                "historical_sip_milliseconds": mapped_value,
                "result": status,
            })
    return {
        "comparison_count": sum(counts.values()),
        "equal_count": counts["EQUAL"],
        "mismatch_count": counts["MISMATCH"],
        "missing_count": counts["MISSING"],
        "mismatch_witnesses": mismatches,
    }


def _record_mismatches(
    candidate_pairs: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    mismatches: list[dict[str, Any]] = []
    status_counts: Counter[str] = Counter()
    contradictory_pairs = 0
    ambiguous_pairs = 0
    asymmetric_pairs = 0
    missing_required_pairs = 0
    unambiguous_contradictions = 0
    ambiguous_contradictions = 0

    for pair in candidate_pairs:
        live_entry = pair["live"]
        historical_entry = pair["historical"]
        live_record = live_entry["record"]
        historical_record = historical_entry["record"]
        mismatch_fields: list[str] = []
        asymmetric_fields: list[str] = []
        missing_required_fields: list[str] = []
        for label, live_field, historical_field, comparison_kind in _FIELD_SPECS:
            field_result = _compare_record_field(live_record, live_field, historical_record,
                                                 historical_field, comparison_kind)
            status = field_result["result"]
            status_counts[status] += 1
            if status in {"MISSING_LIVE", "MISSING_HISTORICAL"}:
                asymmetric_fields.append(label)
            if label in _REQUIRED_STATE_PARITY_FIELDS and status.startswith("MISSING_"):
                missing_required_fields.append(label)
            if status in _MISMATCH_STATUSES:
                mismatch_fields.append(label)
                mismatches.append(
                    {
                        "capture_index": _materialize(live_entry["capture_index"]),
                        "historical_rest_index": _materialize(historical_entry["historical_rest_index"]),
                        "identity_relationship": pair["relationship"],
                        "field": label,
                        "live_present": field_result["live"]["present"],
                        "live_value": field_result["live"].get("value"),
                        "historical_present": field_result["historical"]["present"],
                        "historical_value": field_result["historical"].get("value"),
                        "historical_value_mapped_to_live_unit":
                            field_result["historical_value_mapped_to_live_unit"],
                        "result": status,
                    }
                )
        ambiguous = pair["relationship"] != "one_to_one"
        ambiguous_pairs += ambiguous
        asymmetric_pairs += bool(asymmetric_fields)
        missing_required_pairs += bool(missing_required_fields)
        if mismatch_fields:
            contradictory_pairs += 1
            ambiguous_contradictions += ambiguous
            unambiguous_contradictions += not ambiguous

    mismatch_count = sum(status_counts[name] for name in _MISMATCH_STATUSES)
    return {
        "candidate_comparison_count": len(candidate_pairs),
        "one_to_one_pair_count": len(candidate_pairs) - ambiguous_pairs,
        "ambiguous_candidate_comparison_count": ambiguous_pairs,
        "asymmetric_pair_count": asymmetric_pairs,
        "missing_required_pair_count": missing_required_pairs,
        "comparison_summary": {
            "equal_count": status_counts["EQUAL"],
            "mismatch_count": mismatch_count,
            "missing_live_count": status_counts["MISSING_LIVE"],
            "missing_historical_count": status_counts["MISSING_HISTORICAL"],
            "missing_both_count": status_counts["MISSING_BOTH"],
            "status_counts": dict(sorted(status_counts.items())),
        },
        "mismatch_count": mismatch_count,
        "contradictory_pair_count": contradictory_pairs,
        "unambiguous_contradictory_pair_count": unambiguous_contradictions,
        "ambiguous_contradictory_pair_count": ambiguous_contradictions,
        "mismatches": mismatches,
    }


def _compare_record_field(
    live_record: Mapping[str, Any],
    live_field: str,
    historical_record: Mapping[str, Any],
    historical_field: str,
    comparison_kind: str,
) -> dict[str, Any]:
    live_value = live_record.get(live_field, _MISSING)
    historical_value = historical_record.get(historical_field, _MISSING)
    mapped: Any = None
    if live_value is _MISSING and historical_value is _MISSING:
        result = "MISSING_BOTH"
    elif live_value is _MISSING:
        result = "MISSING_LIVE"
    elif historical_value is _MISSING:
        result = "MISSING_HISTORICAL"
    elif comparison_kind == "ns_to_ms":
        if _is_integer(live_value) and _is_integer(historical_value):
            mapped = historical_value // 1_000_000
            result = "EQUAL" if _native_equal(live_value, mapped) else "MISMATCH"
        else:
            result = "VALUE_AND_REPRESENTATION_MISMATCH"
    elif _native_equal(live_value, historical_value):
        result = "EQUAL"
    elif not _native_structure_equal(live_value, historical_value):
        result = ("REPRESENTATION_MISMATCH" if live_value == historical_value
                  else "VALUE_AND_REPRESENTATION_MISMATCH")
    else:
        result = "MISMATCH"
    return {
        "live": _snapshot_optional(live_value),
        "historical": _snapshot_optional(historical_value),
        "historical_value_mapped_to_live_unit": mapped,
        "result": result,
    }


def _corrections(history: Sequence[dict[str, Any]]) -> dict[str, Any]:
    records: list[dict[str, Any]] = []
    zero = 0
    nonzero = 0
    ambiguous = 0
    for entry in history:
        record = entry["record"]
        if "correction" not in record:
            continue
        value = record["correction"]
        if _is_integer(value) and value == 0:
            zero += 1
            category = "zero"
        elif _is_integer(value):
            nonzero += 1
            category = "nonzero"
        else:
            ambiguous += 1
            category = "ambiguous"
        records.append(
            {
                "historical_rest_index": _materialize(
                    entry["historical_rest_index"]
                ),
                "correction": _snapshot(value),
                "category": category,
            }
        )
    return {
        "records_with_correction_field_count": len(records),
        "records_with_zero_correction_count": zero,
        "records_with_nonzero_correction_count": nonzero,
        "records_with_ambiguous_correction_count": ambiguous,
        "records": records,
    }


def _same_millisecond_ordering(
    requested_symbol: str,
    live: Sequence[dict[str, Any]],
    history: Sequence[dict[str, Any]],
    window: Optional[Mapping[str, int]],
) -> dict[str, Any]:
    live_buckets: dict[int, list[dict[str, Any]]] = defaultdict(list)
    historical_buckets: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for entry in live:
        value = entry["record"].get("t", _MISSING)
        if _is_integer(value):
            live_buckets[value].append(entry)
    for entry in history:
        value = entry["record"].get("sip_timestamp", _MISSING)
        if _is_integer(value):
            historical_buckets[value // 1_000_000].append(entry)

    collision_ms = sorted(ms for ms in set(live_buckets) | set(historical_buckets)
                          if len(live_buckets[ms]) > 1 or len(historical_buckets[ms]) > 1)
    buckets: list[dict[str, Any]] = []
    classifications: Counter[str] = Counter()
    for millisecond in collision_ms:
        live_entries = live_buckets[millisecond]
        historical_entries = historical_buckets[millisecond]
        bucket = _ordering_bucket(requested_symbol, millisecond, live_entries,
                                  historical_entries, window)
        buckets.append(bucket)
        if bucket["is_live_collision_bucket"]:
            classifications[bucket["classification"]] += 1
    return {
        "bucket_count": len(collision_ms),
        "live_collision_bucket_count": sum(len(live_buckets[ms]) > 1 for ms in collision_ms),
        "historical_collision_bucket_count": sum(len(historical_buckets[ms]) > 1
                                                 for ms in collision_ms),
        "reproduced_count": classifications["reproduced"],
        "contradicted_count": classifications["contradicted"],
        "boundary_clipped_incomplete_count": classifications["boundary-clipped/incomplete"],
        "unresolved_count": classifications["otherwise unresolved"],
        "buckets": buckets,
    }


def _ordering_bucket(
    requested_symbol: str,
    millisecond: int,
    live_entries: Sequence[dict[str, Any]],
    historical_entries: Sequence[dict[str, Any]],
    window: Optional[Mapping[str, int]],
) -> dict[str, Any]:
    live_items: list[tuple[tuple[Any, ...], dict[str, Any], dict[str, Any]]] = []
    history_items: list[tuple[tuple[Any, ...], dict[str, Any], dict[str, Any]]] = []
    for entry in live_entries:
        key, descriptor, _ = _live_identity(entry["record"])
        if key is not None:
            live_items.append((key, descriptor, entry))
    for entry in historical_entries:
        key, descriptor, _ = _historical_identity(requested_symbol, entry["record"])
        if key is not None:
            history_items.append((key, descriptor, entry))

    live_keys = [key for key, _, _ in live_items]
    history_keys = [key for key, _, _ in history_items]
    identity_complete = (
        len(live_items) == len(live_entries)
        and len(history_items) == len(historical_entries)
        and len(live_keys) == len(set(live_keys))
        and len(history_keys) == len(set(history_keys))
        and set(live_keys) == set(history_keys)
    )

    live_order = [
        {"capture_index": _materialize(entry["capture_index"]),
         "candidate_identity": descriptor, "q": _field_snapshot(entry["record"], "q")}
        for _, descriptor, entry in live_items
    ]
    sip_values = [entry["record"].get("sip_timestamp", _MISSING)
                  for _, _, entry in history_items]
    sip_comparable = (
        identity_complete
        and all(_is_integer(value) for value in sip_values)
        and len(sip_values) == len(set(sip_values))
    )
    sip_keys, sip_order = _ordered_history(history_items, "sip_timestamp") if sip_comparable else ([], [])
    sip_matches: Optional[bool] = live_keys == sip_keys if sip_comparable else None

    live_q_values = [entry["record"].get("q", _MISSING) for entry in live_entries]
    historical_sequence_values = [entry["record"].get("sequence_number", _MISSING)
                                  for entry in historical_entries]
    sequence_corresponds: Optional[bool] = None
    if identity_complete and all(_is_integer(value) for value in live_q_values) and all(
        _is_integer(value) for value in historical_sequence_values
    ):
        live_by_key = {key: entry for key, _, entry in live_items}
        history_by_key = {key: entry for key, _, entry in history_items}
        sequence_corresponds = all(
            _native_equal(live_by_key[key]["record"]["q"],
                          history_by_key[key]["record"]["sequence_number"])
            for key in live_by_key
        )
    sequence_comparable = (
        identity_complete
        and sequence_corresponds
        and all(_is_integer(value) for value in live_q_values)
        and all(_is_integer(value) for value in historical_sequence_values)
        and len(live_q_values) == len(set(live_q_values))
        and len(historical_sequence_values) == len(set(historical_sequence_values))
    )
    sequence_keys, sequence_order = (
        _ordered_history(history_items, "sequence_number") if sequence_comparable else ([], [])
    )
    sequence_matches: Optional[bool] = live_keys == sequence_keys if sequence_comparable else None

    is_boundary = bool(window and millisecond in {window["sip_start_ms"], window["sip_end_ms"]})
    if not identity_complete:
        classification = "boundary-clipped/incomplete" if is_boundary else "otherwise unresolved"
    elif sip_matches is True and sequence_matches is True:
        classification = "reproduced"
    elif (
        (sip_matches is False and sequence_matches in {False, None})
        or (sequence_matches is False and sip_matches is None)
    ):
        classification = "contradicted"
    else:
        classification = "otherwise unresolved"

    return {
        "sip_millisecond": millisecond,
        "is_live_collision_bucket": len(live_entries) > 1,
        "is_boundary_millisecond": is_boundary,
        "live_trade_count": len(live_entries),
        "historical_trade_count": len(historical_entries),
        "identity_complete_unique_equal_sets": identity_complete,
        "live_capture_fifo_order": live_order,
        "historical_sip_nanosecond_order": sip_order,
        "historical_sequence_order": sequence_order,
        "sip_nanosecond_order_matches_live": sip_matches,
        "historical_sequence_order_matches_live": sequence_matches,
        "sequence_value_parity_complete": sequence_corresponds if identity_complete else None,
        "classification": classification,
    }


def _successful_match_sample(
    one_to_one_pairs: Sequence[dict[str, Any]],
    *,
    limit: int,
) -> list[dict[str, Any]]:
    ordered = sorted(
        one_to_one_pairs,
        key=lambda pair: pair["live"]["position"],
    )
    samples: list[dict[str, Any]] = []
    for pair in ordered[:limit]:
        live = pair["live"]
        historical = pair["historical"]
        samples.append(
            {
                "capture_index": _materialize(live["capture_index"]),
                "historical_rest_index": _materialize(
                    historical["historical_rest_index"]
                ),
                "candidate_identity": pair["candidate_identity"],
                "live_q": _field_snapshot(live["record"], "q"),
                "historical_sequence_number": _field_snapshot(
                    historical["record"], "sequence_number"
                ),
                "live_t": _field_snapshot(live["record"], "t"),
                "historical_sip_timestamp": _field_snapshot(
                    historical["record"], "sip_timestamp"
                ),
            }
        )
    return samples


def _cross_check_report(
    result: Mapping[str, Any],
    capture: Mapping[str, Any],
    report: Mapping[str, Any],
) -> dict[str, Any]:
    """Compare only recomputed factual evidence, never scientific classifications."""

    disagreements: list[dict[str, Any]] = []
    capture_facts, historical = result["capture_integrity"], result["historical_evidence"]
    identity, sequence = result["candidate_identity"], result["sequence_correspondence"]
    sip, ordering = result["sip_timestamp_correspondence"], result["same_millisecond_ordering"]
    records, corrections = result["record_mismatches"], result["corrections"]

    def add(path: str, saved: Any, calculated: Any, witness: Any = None) -> None:
        disagreements.append({"path": path, "saved": _materialize(saved),
                              "calculated": _materialize(calculated), "witness": witness})

    def compare(source: Any, prefix: str,
                checks: Sequence[tuple[Sequence[Any], Any, Any]]) -> None:
        for path, calculated, witness in checks:
            saved = _lookup(source, path)
            if not _native_equal(saved, calculated):
                add(prefix + "." + _path_text(path), saved, calculated, witness)

    compare(capture, "capture", (
        (("schema",), CAPTURE_SCHEMA, None), (("version",), SCHEMA_VERSION, None),
        (("provider",), PROVIDER, None),
        (("event_count",), capture_facts["actual_event_count"], None),
        (("market_time_window",), capture_facts["computed_market_time_window"], None),
    ))
    if not capture_facts["indices_contiguous"]:
        add("capture.events[*].capture_index",
            [event.get("capture_index", "<missing>") for event in capture["events"]],
            list(range(capture_facts["actual_event_count"])))
    for error in capture_facts["errors"]:
        add(error["path"], error["observed"], error["expected"], error)
    for error in historical["errors"]:
        add(error["path"], error.get("value"), "unique historical_rest_index", error)

    checks: list[tuple[Sequence[Any], Any, Any]] = [
        (("schema",), REPORT_SCHEMA, None),
        (("version",), SCHEMA_VERSION, None),
        (("provider",), PROVIDER, None),
        (("symbol",), capture_facts["symbol"], None),
        (("live_capture", "event_count"), capture_facts["actual_event_count"], None),
        (("live_capture", "market_time_window"), capture_facts["computed_market_time_window"], None),
        (("historical_availability", "requested_window"), capture_facts["computed_market_time_window"], None),
        (("historical_availability", "overlap_record_count"), historical["overlap_record_count"], None),
        (("historical_availability", "observed_overlap_window"),
         historical["observed_overlap_window"], None),
    ]

    groups = identity["matched_groups"]
    identity_witness = {
        "candidate_exact_key_group_count": groups,
        "candidate_pair_count": groups,
        **{name + "_count": [g for g in groups if g["relationship"] == name]
           for name in ("one_to_one", "one_to_many", "many_to_one", "many_to_many")},
        "live_unmatched_count": identity["unmatched_live_records"],
        "historical_unmatched_count": identity["unmatched_historical_records"],
    }
    checks.extend((("identity_parity", field), identity[field], witness)
                  for field, witness in identity_witness.items())
    unmatched = identity["historical_unmatched_evidence"]
    checks.extend((("identity_parity", "historical_unmatched_evidence", field),
                   unmatched[field], unmatched[field.replace("_count", "_records")])
                  for field in ("boundary_count", "strict_interior_count", "unknown_scope_count"))
    checks.extend((("identity_parity", "optional_trf_presence", field), value, None)
                  for field, value in identity["optional_trf_presence"].items())
    checks.extend((("identity_parity", field), identity[field], identity[field])
                  for field in ("missing_live_identity_components",
                                "missing_historical_identity_components"))

    sequence_path = ("sequence_parity", "candidate_pair_sequence_parity")
    all_sequence = sequence["all_candidate_comparisons"]
    checks.extend((sequence_path + (field,), all_sequence[field], None)
                  for field in ("comparison_count", "equal_count", "contradiction_count",
                                "missing_count", "ambiguous_candidate_comparison_count"))
    checks.extend((sequence_path + (saved,), sequence[field],
                   sequence["contradiction_witnesses"] if field == "contradiction_count" else None)
                  for saved, field in (("unambiguous_equal_count", "equal_count"),
                                        ("unambiguous_contradiction_count", "contradiction_count"),
                                        ("unambiguous_missing_count", "missing_count")))
    checks.extend((("sip_time_parity", saved), sip[field],
                   sip["mismatch_witnesses"] if field == "mismatch_count" else None)
                  for saved, field in (("comparison_count", "comparison_count"),
                                        ("equal_count", "equal_count"),
                                        ("mismatch_count", "mismatch_count"),
                                        ("unavailable_count", "missing_count")))

    checks.extend((("record_parity", field), records[field], records["mismatches"])
                  for field in ("candidate_comparison_count", "one_to_one_pair_count",
                                "ambiguous_candidate_comparison_count", "asymmetric_pair_count",
                                "missing_required_pair_count", "contradictory_pair_count",
                                "unambiguous_contradictory_pair_count",
                                "ambiguous_contradictory_pair_count"))
    checks.extend((("record_parity", "comparison_summary", field),
                   records["comparison_summary"][field], records["mismatches"])
                  for field in ("equal_count", "mismatch_count", "missing_live_count",
                                "missing_historical_count", "missing_both_count", "status_counts"))
    checks.append((("identity_parity", "contradictory_record_evidence_count"),
                   records["contradictory_pair_count"], records["mismatches"]))
    checks.extend((("corrections", field), corrections[field], corrections["records"])
                  for field in ("records_with_correction_field_count",
                                "records_with_zero_correction_count",
                                "records_with_nonzero_correction_count",
                                "records_with_ambiguous_correction_count"))
    checks.extend((("same_millisecond_collisions", field), ordering[field], None)
                  for field in ("bucket_count", "live_collision_bucket_count",
                                "historical_collision_bucket_count"))
    compare(report, "report", checks)

    saved_buckets = _lookup(report, ("same_millisecond_collisions", "buckets"))
    if not isinstance(saved_buckets, list):
        add("report.same_millisecond_collisions.buckets", saved_buckets,
            "JSON array", ordering["buckets"])
    else:
        for bucket in ordering["buckets"]:
            matches = [(index, saved) for index, saved in enumerate(saved_buckets)
                       if isinstance(saved, Mapping) and _native_equal(
                           saved.get("sip_millisecond", _MISSING), bucket["sip_millisecond"])]
            if len(matches) != 1:
                add("report.same_millisecond_collisions.buckets"
                    f"[sip_millisecond={bucket['sip_millisecond']}]",
                    len(matches), 1, bucket)
                continue
            saved_index, _ = matches[0]
            compare(report, "report", tuple(
                (("same_millisecond_collisions", "buckets", saved_index, field),
                 bucket[field], bucket)
                for field in ("live_trade_count", "historical_trade_count",
                              "sip_nanosecond_order_matches_live",
                              "historical_sequence_order_matches_live",
                              "sequence_value_parity_complete")))

    status = VERIFIED if not disagreements else DISAGREEMENT
    return {"status": status, "verified": not disagreements, "disagreements": disagreements}


def _render_samples(lines: list[str], samples: Sequence[Mapping[str, Any]]) -> None:
    lines.extend(("", "Successful-match sample (first 3 one-to-one matches):"))
    if not samples:
        lines.append("  none")
        return
    for sample in samples:
        lines.append(
            "  capture_index "
            + _display(sample["capture_index"])
            + " <-> historical_rest_index "
            + _display(sample["historical_rest_index"])
        )
        lines.append("    identity: " + _display(sample["candidate_identity"]))
        lines.append("    live q: " + _display(sample["live_q"]))
        lines.append(
            "    historical sequence_number: "
            + _display(sample["historical_sequence_number"])
        )
        lines.append("    live t: " + _display(sample["live_t"]))
        lines.append(
            "    historical sip_timestamp: "
            + _display(sample["historical_sip_timestamp"])
        )


def _render_witnesses(lines: list[str], result: Mapping[str, Any]) -> None:
    identity = result["candidate_identity"]
    witness_groups = (
        ("Ambiguous candidate-identity group witnesses",
         [group for group in identity["matched_groups"] if group["relationship"] != "one_to_one"]),
        ("Unmatched live identity witnesses", identity["unmatched_live_records"]),
        ("Unmatched historical identity witnesses", identity["unmatched_historical_records"]),
        ("Missing live identity-component witnesses", identity["missing_live_identity_components"]),
        ("Missing historical identity-component witnesses",
         identity["missing_historical_identity_components"]),
        ("Sequence contradiction witnesses", result["sequence_correspondence"]["contradiction_witnesses"]),
        ("SIP timestamp mismatch witnesses", result["sip_timestamp_correspondence"]["mismatch_witnesses"]),
        ("Record mismatch witnesses", result["record_mismatches"]["mismatches"]),
        ("Strict-interior unmatched historical witnesses",
         identity["historical_unmatched_evidence"]["strict_interior_records"]),
        ("Ordering contradiction witnesses",
         [bucket for bucket in result["same_millisecond_ordering"]["buckets"]
          if bucket["is_live_collision_bucket"] and bucket["classification"] == "contradicted"]),
    )
    for title, witnesses in witness_groups:
        lines.extend(("", title + ":"))
        lines.extend("  " + value for value in ([_display(w) for w in witnesses] or ["none"]))


def _lookup(value: Any, path: Sequence[Any]) -> Any:
    current = value
    for component in path:
        if isinstance(component, int):
            if not isinstance(current, list) or component >= len(current):
                return _MISSING
            current = current[component]
        else:
            if not isinstance(current, Mapping) or component not in current:
                return _MISSING
            current = current[component]
    return current


def _path_text(path: Sequence[Any]) -> str:
    text = ""
    for component in path:
        if isinstance(component, int):
            text += f"[{component}]"
        else:
            text += ("." if text else "") + str(component)
    return text


def _relationship(live_count: int, historical_count: int) -> str:
    if live_count == 1 and historical_count == 1:
        return "one_to_one"
    if live_count == 1:
        return "one_to_many"
    if historical_count == 1:
        return "many_to_one"
    return "many_to_many"


def _historical_unmatched_witness(
    requested_symbol: str,
    entry: Mapping[str, Any],
) -> dict[str, Any]:
    _, descriptor, missing = _historical_identity(
        requested_symbol, entry["record"]
    )
    return {
        "historical_rest_index": _materialize(entry["historical_rest_index"]),
        "candidate_identity": descriptor,
        "missing_required_fields": missing,
        "sip_timestamp": _field_snapshot(entry["record"], "sip_timestamp"),
    }


def _live_entry_witness(entry: Mapping[str, Any]) -> dict[str, Any]:
    _, descriptor, missing = _live_identity(entry["record"])
    return {
        "capture_index": _materialize(entry["capture_index"]),
        "candidate_identity": descriptor,
        "missing_required_fields": missing,
        "t": _field_snapshot(entry["record"], "t"),
    }


def _ordered_history(
    items: Sequence[tuple[tuple[Any, ...], dict[str, Any], dict[str, Any]]],
    field: str,
) -> tuple[list[tuple[Any, ...]], list[dict[str, Any]]]:
    ordered = sorted(items, key=lambda item: item[2]["record"][field])
    return (
        [key for key, _, _ in ordered],
        [_historical_order_witness(descriptor, entry) for _, descriptor, entry in ordered],
    )


def _historical_order_witness(
    descriptor: Mapping[str, Any], entry: Mapping[str, Any]
) -> dict[str, Any]:
    return {
        "historical_rest_index": _materialize(entry["historical_rest_index"]),
        "candidate_identity": descriptor,
        "sip_timestamp": _field_snapshot(entry["record"], "sip_timestamp"),
        "sequence_number": _field_snapshot(entry["record"], "sequence_number"),
    }


def _optional_token(record: Mapping[str, Any], field: str) -> tuple[Any, ...]:
    if field not in record:
        return ("missing",)
    return ("present", _typed_token(record[field]))


def _typed_token(value: Any) -> tuple[Any, ...]:
    if value is None:
        return ("null",)
    if isinstance(value, bool):
        return ("boolean", value)
    if isinstance(value, int):
        return ("integer", value)
    if isinstance(value, float):
        return ("number", repr(value))
    if isinstance(value, str):
        return ("string", value)
    if isinstance(value, list):
        return ("array", tuple(_typed_token(item) for item in value))
    if isinstance(value, Mapping):
        return (
            "object",
            tuple(
                sorted(
                    (str(key), _typed_token(field_value))
                    for key, field_value in value.items()
                )
            ),
        )
    return (type(value).__name__, repr(value))


def _native_equal(first: Any, second: Any) -> bool:
    if first is _MISSING or second is _MISSING:
        return first is second
    if type(first) is not type(second):
        return False
    if isinstance(first, Mapping):
        return (
            set(first) == set(second)
            and all(_native_equal(first[key], second[key]) for key in first)
        )
    if isinstance(first, list):
        return len(first) == len(second) and all(
            _native_equal(left, right) for left, right in zip(first, second)
        )
    return first == second


def _native_structure_equal(first: Any, second: Any) -> bool:
    if type(first) is not type(second):
        return False
    if isinstance(first, Mapping):
        return set(first) == set(second) and all(
            _native_structure_equal(first[key], second[key]) for key in first
        )
    if isinstance(first, list):
        return len(first) == len(second) and all(
            _native_structure_equal(left, right)
            for left, right in zip(first, second)
        )
    return True


def _field_snapshot(record: Mapping[str, Any], field: str) -> dict[str, Any]:
    return _snapshot_optional(record.get(field, _MISSING))


def _snapshot_optional(value: Any) -> dict[str, Any]:
    if value is _MISSING:
        return {"present": False}
    snapshot = _snapshot(value)
    snapshot["present"] = True
    return snapshot


def _snapshot(value: Any) -> dict[str, Any]:
    return {"type": _native_type(value), "value": value}


def _native_type(value: Any) -> str:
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
    if isinstance(value, Mapping):
        return "object"
    return type(value).__name__


def _materialize(value: Any) -> Any:
    return "<missing>" if value is _MISSING else value


def _is_integer(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _display(value: Any) -> str:
    return json.dumps(
        _materialize(value),
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _yes_no(value: Any) -> str:
    return "yes" if value is True else "no"


if __name__ == "__main__":
    raise SystemExit(main())
