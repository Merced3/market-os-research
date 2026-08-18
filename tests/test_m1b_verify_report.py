from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from io import StringIO
import json
import os
from pathlib import Path
import sys
import tempfile
from typing import Any, Mapping, Sequence
import unittest


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from tools.m1b_verify_report import (  # noqa: E402
    main,
    render_verification,
    verify_artifacts,
)


CAPTURE_SCHEMA = "market_os.m1b.massive_live_capture"
REPORT_SCHEMA = "market_os.m1b.massive_seam_comparison"
PROVIDER = "massive_polygon"
SYMBOL = "QQQ"
CAPTURE_STARTED_AT = "2030-03-17T14:30:00+00:00"
CAPTURE_ENDED_AT = "2030-03-17T14:30:01+00:00"


class M1BIndependentVerifierFixtureTests(unittest.TestCase):
    def test_a_perfect_match_recomputes_exact_counts_and_sample(self) -> None:
        capture, report = _perfect_documents()

        result = verify_artifacts(capture, report)

        self.assertEqual(result["capture_integrity"]["declared_event_count"], 4)
        self.assertEqual(result["capture_integrity"]["actual_event_count"], 4)
        self.assertTrue(result["capture_integrity"]["indices_contiguous"])
        self.assertTrue(result["capture_integrity"]["schema_consistent"])
        self.assertTrue(result["capture_integrity"]["provider_consistent"])
        self.assertTrue(result["capture_integrity"]["symbol_consistent"])
        self.assertTrue(
            result["capture_integrity"]["market_time_window_consistent"]
        )
        self.assertEqual(result["historical_evidence"]["overlap_record_count"], 4)

        identity = result["candidate_identity"]
        self.assertEqual(identity["candidate_exact_key_group_count"], 4)
        self.assertEqual(identity["candidate_pair_count"], 4)
        self.assertEqual(identity["one_to_one_count"], 4)
        self.assertEqual(identity["one_to_many_count"], 0)
        self.assertEqual(identity["many_to_one_count"], 0)
        self.assertEqual(identity["many_to_many_count"], 0)
        self.assertEqual(identity["live_unmatched_count"], 0)
        self.assertEqual(identity["historical_unmatched_count"], 0)
        self.assertEqual(
            identity["historical_unmatched_evidence"]["boundary_count"], 0
        )
        self.assertEqual(
            identity["historical_unmatched_evidence"]["strict_interior_count"],
            0,
        )

        sequence = result["sequence_correspondence"]
        self.assertEqual(sequence["comparison_count"], 4)
        self.assertEqual(sequence["equal_count"], 4)
        self.assertEqual(sequence["contradiction_count"], 0)
        self.assertEqual(sequence["missing_live_count"], 0)
        self.assertEqual(sequence["missing_historical_count"], 0)
        self.assertEqual(sequence["missing_both_count"], 0)

        sip = result["sip_timestamp_correspondence"]
        self.assertEqual(sip["comparison_count"], 4)
        self.assertEqual(sip["equal_count"], 4)
        self.assertEqual(sip["mismatch_count"], 0)
        self.assertEqual(sip["missing_count"], 0)

        ordering = result["same_millisecond_ordering"]
        self.assertEqual(ordering["bucket_count"], 1)
        self.assertEqual(ordering["live_collision_bucket_count"], 1)
        self.assertEqual(ordering["historical_collision_bucket_count"], 1)
        self.assertEqual(ordering["reproduced_count"], 1)
        self.assertEqual(ordering["contradicted_count"], 0)
        self.assertEqual(ordering["boundary_clipped_incomplete_count"], 0)
        self.assertEqual(ordering["unresolved_count"], 0)

        mismatches = result["record_mismatches"]
        self.assertEqual(mismatches["candidate_comparison_count"], 4)
        self.assertEqual(mismatches["mismatch_count"], 0)
        self.assertEqual(mismatches["mismatches"], [])

        corrections = result["corrections"]
        self.assertEqual(corrections["records_with_correction_field_count"], 2)
        self.assertEqual(corrections["records_with_zero_correction_count"], 1)
        self.assertEqual(corrections["records_with_nonzero_correction_count"], 1)
        self.assertEqual(
            corrections["records_with_ambiguous_correction_count"], 0
        )

        self.assertEqual(
            [sample["capture_index"] for sample in result["successful_match_sample"]],
            [0, 1, 2],
        )
        self.assertTrue(result["report_cross_check"]["verified"])
        self.assertEqual(
            result["report_cross_check"]["status"],
            "REPORT CONSISTENCY: VERIFIED",
        )

    def test_b_one_sequence_corruption_has_one_exact_witness(self) -> None:
        capture, report = _perfect_documents()
        historical = report["historical_overlap_evidence"][0]["provider_record"]
        historical["sequence_number"] = 999
        _set_saved_sequence_counts(report, equal=3, contradiction=1, missing=0)
        _set_saved_record_counts(
            report,
            equal=47,
            mismatch=1,
            contradictory_pairs=1,
        )

        result = verify_artifacts(capture, report)

        sequence = result["sequence_correspondence"]
        self.assertEqual(sequence["equal_count"], 3)
        self.assertEqual(sequence["contradiction_count"], 1)
        self.assertEqual(sequence["missing_live_count"], 0)
        self.assertEqual(sequence["missing_historical_count"], 0)
        self.assertEqual(sequence["missing_both_count"], 0)
        self.assertEqual(len(sequence["contradiction_witnesses"]), 1)
        rendered = render_verification(result)
        self.assertIn("Sequence contradiction witnesses:", rendered)
        self.assertIn('"capture_index":0', rendered)
        self.assertIn('"historical_rest_index":0', rendered)
        self.assertIn('"value":10', rendered)
        self.assertIn('"value":999', rendered)
        self.assertTrue(result["report_cross_check"]["verified"])

    def test_c_reversed_same_millisecond_order_is_one_contradiction(self) -> None:
        millisecond = 1_000
        live_records = [
            _live_record("B", millisecond, 12, conditions=[12]),
            _live_record("C", millisecond, 11, conditions=[11]),
        ]
        # The historical identities are in the opposite SIP-nanosecond and
        # sequence order while each identity retains its matching sequence.
        history = [
            _historical_record(
                "C", millisecond, 11, sip_offset_ns=100, conditions=[11]
            ),
            _historical_record(
                "B", millisecond, 12, sip_offset_ns=200, conditions=[12]
            ),
        ]
        capture = _capture(live_records)
        report = _saved_report(
            capture,
            history,
            one_to_one=2,
            candidate_pair_count=2,
            sequence_equal=2,
            sip_equal=2,
            record_equal=24,
            record_comparison_count=2,
            collision_buckets=[
                _saved_bucket(
                    millisecond,
                    live_count=2,
                    historical_count=2,
                    sip_matches=False,
                    sequence_matches=False,
                )
            ],
            live_collision_bucket_count=1,
            historical_collision_bucket_count=1,
        )

        result = verify_artifacts(capture, report)

        self.assertEqual(result["sequence_correspondence"]["equal_count"], 2)
        self.assertEqual(
            result["sequence_correspondence"]["contradiction_count"], 0
        )
        ordering = result["same_millisecond_ordering"]
        self.assertEqual(ordering["reproduced_count"], 0)
        self.assertEqual(ordering["contradicted_count"], 1)
        self.assertEqual(ordering["boundary_clipped_incomplete_count"], 0)
        self.assertEqual(ordering["unresolved_count"], 0)
        rendered = render_verification(result)
        self.assertIn("Ordering contradiction witnesses:", rendered)
        self.assertIn('"sip_millisecond":1000', rendered)
        self.assertIn('"live_capture_fifo_order"', rendered)
        self.assertIn('"historical_sip_nanosecond_order"', rendered)
        self.assertIn('"historical_sequence_order"', rendered)
        self.assertTrue(result["report_cross_check"]["verified"])

    def test_d_final_millisecond_extra_is_boundary_not_strict_interior(self) -> None:
        capture, report = _extra_historical_documents(extra_millisecond=1_002)

        result = verify_artifacts(capture, report)

        identity = result["candidate_identity"]
        self.assertEqual(identity["one_to_one_count"], 3)
        self.assertEqual(identity["historical_unmatched_count"], 1)
        evidence = identity["historical_unmatched_evidence"]
        self.assertEqual(evidence["boundary_count"], 1)
        self.assertEqual(evidence["strict_interior_count"], 0)
        self.assertEqual(
            evidence["boundary_records"][0]["historical_rest_index"], 3
        )
        ordering = result["same_millisecond_ordering"]
        self.assertEqual(ordering["live_collision_bucket_count"], 0)
        self.assertEqual(ordering["contradicted_count"], 0)
        self.assertTrue(result["report_cross_check"]["verified"])

    def test_e_interior_extra_is_distinct_from_boundary_clipping(self) -> None:
        capture, report = _extra_historical_documents(extra_millisecond=1_001)
        report["identity_parity"]["historical_unmatched_evidence"][
            "boundary_count"
        ] = 0
        report["identity_parity"]["historical_unmatched_evidence"][
            "strict_interior_count"
        ] = 1

        result = verify_artifacts(capture, report)

        identity = result["candidate_identity"]
        self.assertEqual(identity["historical_unmatched_count"], 1)
        evidence = identity["historical_unmatched_evidence"]
        self.assertEqual(evidence["boundary_count"], 0)
        self.assertEqual(evidence["strict_interior_count"], 1)
        self.assertEqual(
            evidence["strict_interior_records"][0]["historical_rest_index"],
            3,
        )
        ordering = result["same_millisecond_ordering"]
        self.assertEqual(ordering["live_collision_bucket_count"], 0)
        self.assertEqual(ordering["contradicted_count"], 0)
        self.assertTrue(result["report_cross_check"]["verified"])

    def test_f_conditions_order_is_preserved_in_exact_mismatch_witness(self) -> None:
        live = _live_record("A", 1_000, 10, conditions=[10, 2, 41])
        historical = _historical_record(
            "A", 1_000, 10, conditions=[2, 10, 41]
        )
        capture = _capture([live])
        report = _saved_report(
            capture,
            [historical],
            one_to_one=1,
            candidate_pair_count=1,
            sequence_equal=1,
            sip_equal=1,
            record_equal=11,
            record_mismatch=1,
            record_comparison_count=1,
            contradictory_pairs=1,
        )

        result = verify_artifacts(capture, report)

        mismatches = result["record_mismatches"]
        self.assertEqual(mismatches["mismatch_count"], 1)
        self.assertEqual(len(mismatches["mismatches"]), 1)
        mismatch = mismatches["mismatches"][0]
        self.assertEqual(mismatch["capture_index"], 0)
        self.assertEqual(mismatch["historical_rest_index"], 0)
        self.assertEqual(mismatch["field"], "conditions")
        self.assertEqual(mismatch["live_value"], [10, 2, 41])
        self.assertEqual(mismatch["historical_value"], [2, 10, 41])
        rendered = render_verification(result)
        self.assertIn("Record mismatch witnesses:", rendered)
        self.assertIn("[10,2,41]", rendered)
        self.assertIn("[2,10,41]", rendered)
        self.assertTrue(result["report_cross_check"]["verified"])

    def test_g_corrupted_saved_count_identifies_exact_report_path(self) -> None:
        capture, report = _perfect_documents()
        report["sequence_parity"]["candidate_pair_sequence_parity"][
            "equal_count"
        ] = 3

        result = verify_artifacts(capture, report)

        cross_check = result["report_cross_check"]
        self.assertFalse(cross_check["verified"])
        self.assertEqual(
            cross_check["status"],
            "REPORT CONSISTENCY: DISAGREEMENT DETECTED",
        )
        disagreement = next(
            item
            for item in cross_check["disagreements"]
            if item["path"]
            == "report.sequence_parity.candidate_pair_sequence_parity.equal_count"
        )
        self.assertEqual(disagreement["saved"], 3)
        self.assertEqual(disagreement["calculated"], 4)
        rendered = render_verification(result)
        self.assertIn(
            "report.sequence_parity.candidate_pair_sequence_parity.equal_count",
            rendered,
        )
        self.assertIn("saved value: 3", rendered)
        self.assertIn("independently calculated value: 4", rendered)

    def test_additional_persisted_factual_counters_cannot_hide_behind_verified(self) -> None:
        cases = (
            (("identity_parity", "optional_trf_presence", "live_present_count"),
             "report.identity_parity.optional_trf_presence.live_present_count"),
            (("sequence_parity", "candidate_pair_sequence_parity",
              "ambiguous_candidate_comparison_count"),
             "report.sequence_parity.candidate_pair_sequence_parity."
             "ambiguous_candidate_comparison_count"),
            (("record_parity", "one_to_one_pair_count"),
             "report.record_parity.one_to_one_pair_count"),
            (("record_parity", "comparison_summary", "equal_count"),
             "report.record_parity.comparison_summary.equal_count"),
            (("identity_parity", "contradictory_record_evidence_count"),
             "report.identity_parity.contradictory_record_evidence_count"),
        )
        for path, expected_path in cases:
            with self.subTest(path=expected_path):
                capture, report = _perfect_documents()
                target: dict[str, Any] = report
                for component in path[:-1]:
                    target = target[component]
                target[path[-1]] += 1

                cross_check = verify_artifacts(capture, report)["report_cross_check"]

                self.assertFalse(cross_check["verified"])
                self.assertIn(
                    expected_path,
                    {item["path"] for item in cross_check["disagreements"]},
                )

    def test_missing_live_and_historical_sequences_are_distinguished(self) -> None:
        live_a = _live_record("A", 1_000, 10)
        live_b = _live_record("B", 1_001, 11)
        del live_a["q"]
        historical_a = _historical_record("A", 1_000, 10)
        historical_b = _historical_record("B", 1_001, 11)
        del historical_b["sequence_number"]
        capture = _capture([live_a, live_b])
        report = _saved_report(
            capture,
            [historical_a, historical_b],
            one_to_one=2,
            candidate_pair_count=2,
            sequence_missing=2,
            sip_equal=2,
            record_equal=22,
            record_comparison_count=2,
            record_missing_live=1,
            record_missing_historical=1,
        )

        result = verify_artifacts(capture, report)

        sequence = result["sequence_correspondence"]
        self.assertEqual(sequence["equal_count"], 0)
        self.assertEqual(sequence["contradiction_count"], 0)
        self.assertEqual(sequence["missing_live_count"], 1)
        self.assertEqual(sequence["missing_historical_count"], 1)
        self.assertEqual(sequence["missing_both_count"], 0)
        self.assertTrue(result["report_cross_check"]["verified"])

    def test_collision_with_missing_sequences_stays_unavailable(self) -> None:
        live_records = [
            _live_record("A", 1_000, 10),
            _live_record("B", 1_000, 11),
        ]
        history = [
            _historical_record("A", 1_000, 10, sip_offset_ns=100),
            _historical_record("B", 1_000, 11, sip_offset_ns=200),
        ]
        for record in live_records:
            del record["q"]
        for record in history:
            del record["sequence_number"]
        capture = _capture(live_records)
        report = _saved_report(
            capture,
            history,
            one_to_one=2,
            candidate_pair_count=2,
            sequence_missing=2,
            sip_equal=2,
            record_equal=22,
            record_missing_both=2,
            record_comparison_count=2,
            collision_buckets=[
                _saved_bucket(
                    1_000,
                    live_count=2,
                    historical_count=2,
                    sip_matches=True,
                    sequence_matches=None,
                    sequence_value_parity_complete=None,
                )
            ],
            live_collision_bucket_count=1,
            historical_collision_bucket_count=1,
        )

        result = verify_artifacts(capture, report)

        ordering = result["same_millisecond_ordering"]
        self.assertIsNone(
            ordering["buckets"][0]["sequence_value_parity_complete"]
        )
        self.assertEqual(ordering["unresolved_count"], 1)
        self.assertTrue(result["report_cross_check"]["verified"])

    def test_missing_historical_identity_uses_saved_rest_index_contract(self) -> None:
        live = _live_record("A", 1_000, 10)
        historical = _historical_record("A", 1_000, 10)
        del historical["exchange"]
        capture = _capture([live])
        report = _saved_report(
            capture,
            [historical],
            one_to_one=0,
            candidate_pair_count=0,
            live_unmatched=1,
        )
        report["identity_parity"]["missing_historical_identity_components"] = [
            {"rest_index": 0, "missing_required_fields": ["exchange"]}
        ]

        result = verify_artifacts(capture, report)

        self.assertEqual(
            result["candidate_identity"][
                "missing_historical_identity_components"
            ],
            [{"rest_index": 0, "missing_required_fields": ["exchange"]}],
        )
        rendered = render_verification(result)
        self.assertIn("Unmatched live identity witnesses:", rendered)
        self.assertIn("Missing historical identity-component witnesses:", rendered)
        self.assertIn('"missing_required_fields":["exchange"]', rendered)
        self.assertTrue(result["report_cross_check"]["verified"])

    def test_candidate_identity_cardinalities_are_group_counts(self) -> None:
        live_records = [
            _live_record("ONE", 1_000, 10),
            _live_record("ONE-MANY", 1_001, 20),
            _live_record("MANY-ONE", 1_002, 30),
            _live_record("MANY-ONE", 1_002, 30),
            _live_record("MANY-MANY", 1_003, 40),
            _live_record("MANY-MANY", 1_003, 40),
        ]
        history = [
            _historical_record("ONE", 1_000, 10),
            _historical_record("ONE-MANY", 1_001, 20),
            _historical_record("ONE-MANY", 1_001, 20),
            _historical_record("MANY-ONE", 1_002, 30),
            _historical_record("MANY-MANY", 1_003, 40),
            _historical_record("MANY-MANY", 1_003, 40),
        ]
        capture = _capture(live_records)
        report = _saved_report(
            capture,
            history,
            one_to_one=1,
            one_to_many=1,
            many_to_one=1,
            many_to_many=1,
            candidate_pair_count=5,
            sequence_equal=1,
            sequence_all_equal=9,
            sequence_ambiguous_candidate_count=8,
            sip_equal=9,
            record_equal=108,
            record_comparison_count=9,
            record_one_to_one_pair_count=1,
            record_ambiguous_candidate_count=8,
            collision_buckets=[
                _saved_bucket(
                    1_001,
                    live_count=1,
                    historical_count=2,
                    sip_matches=None,
                    sequence_matches=None,
                    sequence_value_parity_complete=None,
                ),
                _saved_bucket(
                    1_002,
                    live_count=2,
                    historical_count=1,
                    sip_matches=None,
                    sequence_matches=None,
                    sequence_value_parity_complete=None,
                ),
                _saved_bucket(
                    1_003,
                    live_count=2,
                    historical_count=2,
                    sip_matches=None,
                    sequence_matches=None,
                    sequence_value_parity_complete=None,
                ),
            ],
            live_collision_bucket_count=2,
            historical_collision_bucket_count=2,
        )

        result = verify_artifacts(capture, report)

        identity = result["candidate_identity"]
        self.assertEqual(identity["candidate_exact_key_group_count"], 4)
        self.assertEqual(identity["candidate_pair_count"], 5)
        self.assertEqual(identity["one_to_one_count"], 1)
        self.assertEqual(identity["one_to_many_count"], 1)
        self.assertEqual(identity["many_to_one_count"], 1)
        self.assertEqual(identity["many_to_many_count"], 1)
        self.assertEqual(identity["live_unmatched_count"], 0)
        self.assertEqual(identity["historical_unmatched_count"], 0)
        rendered = render_verification(result)
        self.assertIn("Ambiguous candidate-identity group witnesses:", rendered)
        self.assertIn('"relationship":"one_to_many"', rendered)
        self.assertIn('"relationship":"many_to_one"', rendered)
        self.assertIn('"relationship":"many_to_many"', rendered)
        self.assertTrue(result["report_cross_check"]["verified"])


class M1BIndependentVerifierCliTests(unittest.TestCase):
    def test_cli_success_is_read_only_and_prints_human_auditable_result(self) -> None:
        capture, report = _perfect_documents()

        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            capture_path, report_path = _write_documents(root, capture, report)
            files_before = sorted(path.name for path in root.iterdir())
            capture_before = capture_path.read_bytes()
            report_before = report_path.read_bytes()
            stdout = StringIO()
            stderr = StringIO()

            with redirect_stdout(stdout), redirect_stderr(stderr):
                exit_code = main([str(capture_path), str(report_path)])

            self.assertEqual(exit_code, 0)
            self.assertEqual(stderr.getvalue(), "")
            self.assertIn("M1B INDEPENDENT REPORT VERIFIER", stdout.getvalue())
            self.assertIn("Sequence correspondence", stdout.getvalue())
            self.assertIn("Same-millisecond ordering", stdout.getvalue())
            self.assertIn("REPORT CONSISTENCY: VERIFIED", stdout.getvalue())
            self.assertEqual(capture_path.read_bytes(), capture_before)
            self.assertEqual(report_path.read_bytes(), report_before)
            self.assertEqual(
                sorted(path.name for path in root.iterdir()), files_before
            )

    def test_cli_corrupted_report_exits_nonzero_without_mutating_inputs(self) -> None:
        capture, report = _perfect_documents()
        report["sequence_parity"]["candidate_pair_sequence_parity"][
            "equal_count"
        ] = 3

        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            capture_path, report_path = _write_documents(root, capture, report)
            files_before = sorted(path.name for path in root.iterdir())
            capture_before = capture_path.read_bytes()
            report_before = report_path.read_bytes()
            stdout = StringIO()
            stderr = StringIO()

            with redirect_stdout(stdout), redirect_stderr(stderr):
                exit_code = main([str(capture_path), str(report_path)])

            self.assertNotEqual(exit_code, 0)
            combined = stdout.getvalue() + stderr.getvalue()
            self.assertIn("REPORT CONSISTENCY: DISAGREEMENT DETECTED", combined)
            self.assertIn(
                "report.sequence_parity.candidate_pair_sequence_parity.equal_count",
                combined,
            )
            self.assertNotIn("Traceback", combined)
            self.assertEqual(capture_path.read_bytes(), capture_before)
            self.assertEqual(report_path.read_bytes(), report_before)
            self.assertEqual(
                sorted(path.name for path in root.iterdir()), files_before
            )


def _live_record(
    trade_id: str,
    sip_millisecond: int,
    sequence: int,
    *,
    conditions: Sequence[int] = (12, 37),
    exchange: int = 4,
    trf_id: int = 201,
) -> dict[str, Any]:
    return {
        "ev": "T",
        "sym": SYMBOL,
        "x": exchange,
        "trfi": trf_id,
        "i": trade_id,
        "p": 500.0 + sequence / 100,
        "s": sequence,
        "ds": f"{sequence}.0000",
        "c": list(conditions),
        "z": 3,
        "t": sip_millisecond,
        "pt": sip_millisecond - 1,
        "trft": sip_millisecond - 2,
        "q": sequence,
    }


def _historical_record(
    trade_id: str,
    sip_millisecond: int,
    sequence: int,
    *,
    conditions: Sequence[int] = (12, 37),
    sip_offset_ns: int = 100,
    exchange: int = 4,
    trf_id: int = 201,
    correction: Any = None,
) -> dict[str, Any]:
    record = {
        "exchange": exchange,
        "trf_id": trf_id,
        "id": trade_id,
        "price": 500.0 + sequence / 100,
        "size": sequence,
        "decimal_size": f"{sequence}.0000",
        "conditions": list(conditions),
        "tape": 3,
        "sip_timestamp": sip_millisecond * 1_000_000 + sip_offset_ns,
        "participant_timestamp": (sip_millisecond - 1) * 1_000_000 + 100,
        "trf_timestamp": (sip_millisecond - 2) * 1_000_000 + 100,
        "sequence_number": sequence,
    }
    if correction is not None:
        record["correction"] = correction
    return record


def _capture(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    copied_records = [deepcopy(dict(record)) for record in records]
    sip_values = [record["t"] for record in copied_records]
    return {
        "schema": CAPTURE_SCHEMA,
        "version": 1,
        "provider": PROVIDER,
        "symbol": SYMBOL,
        "capture_started_at_utc": CAPTURE_STARTED_AT,
        "capture_ended_at_utc": CAPTURE_ENDED_AT,
        "event_count": len(copied_records),
        "market_time_window": {
            "sip_start_ms": min(sip_values),
            "sip_end_ms": max(sip_values),
        },
        "events": [
            {
                "capture_index": capture_index,
                "provider_record": provider_record,
            }
            for capture_index, provider_record in enumerate(copied_records)
        ],
    }


def _perfect_documents() -> tuple[dict[str, Any], dict[str, Any]]:
    live_records = [
        _live_record("A", 1_000, 10, conditions=[10]),
        _live_record("B", 1_001, 11, conditions=[11]),
        _live_record("C", 1_001, 12, conditions=[12]),
        _live_record("D", 1_002, 13, conditions=[13]),
    ]
    history = [
        _historical_record(
            "A", 1_000, 10, conditions=[10], correction=0
        ),
        _historical_record(
            "B", 1_001, 11, conditions=[11], sip_offset_ns=100
        ),
        _historical_record(
            "C", 1_001, 12, conditions=[12], sip_offset_ns=200
        ),
        _historical_record(
            "D", 1_002, 13, conditions=[13], correction=2
        ),
    ]
    capture = _capture(live_records)
    report = _saved_report(
        capture,
        history,
        one_to_one=4,
        candidate_pair_count=4,
        sequence_equal=4,
        sip_equal=4,
        record_equal=48,
        record_comparison_count=4,
        collision_buckets=[
            _saved_bucket(
                1_001,
                live_count=2,
                historical_count=2,
                sip_matches=True,
                sequence_matches=True,
            )
        ],
        live_collision_bucket_count=1,
        historical_collision_bucket_count=1,
        correction_field_count=2,
        zero_correction_count=1,
        nonzero_correction_count=1,
    )
    return capture, report


def _extra_historical_documents(
    *, extra_millisecond: int
) -> tuple[dict[str, Any], dict[str, Any]]:
    live_records = [
        _live_record("A", 1_000, 10, conditions=[10]),
        _live_record("B", 1_001, 11, conditions=[11]),
        _live_record("C", 1_002, 12, conditions=[12]),
    ]
    history = [
        _historical_record("A", 1_000, 10, conditions=[10]),
        _historical_record("B", 1_001, 11, conditions=[11]),
        _historical_record("C", 1_002, 12, conditions=[12]),
        _historical_record(
            "EXTRA",
            extra_millisecond,
            99,
            conditions=[99],
            sip_offset_ns=500,
        ),
    ]
    capture = _capture(live_records)
    report = _saved_report(
        capture,
        history,
        one_to_one=3,
        candidate_pair_count=3,
        historical_unmatched=1,
        boundary_unmatched=1,
        sequence_equal=3,
        sip_equal=3,
        record_equal=36,
        record_comparison_count=3,
        collision_buckets=[
            _saved_bucket(
                extra_millisecond,
                live_count=1,
                historical_count=2,
                sip_matches=None,
                sequence_matches=None,
                sequence_value_parity_complete=None,
            )
        ],
        live_collision_bucket_count=0,
        historical_collision_bucket_count=1,
    )
    return capture, report


def _saved_bucket(
    sip_millisecond: int,
    *,
    live_count: int,
    historical_count: int,
    sip_matches: Any,
    sequence_matches: Any,
    sequence_value_parity_complete: Any = True,
) -> dict[str, Any]:
    return {
        "sip_millisecond": sip_millisecond,
        "live_trade_count": live_count,
        "historical_trade_count": historical_count,
        "sip_nanosecond_order_matches_live": sip_matches,
        "historical_sequence_order_matches_live": sequence_matches,
        "sequence_value_parity_complete": sequence_value_parity_complete,
    }


def _saved_report(
    capture: Mapping[str, Any],
    history: Sequence[Mapping[str, Any]],
    *,
    one_to_one: int,
    candidate_pair_count: int,
    one_to_many: int = 0,
    many_to_one: int = 0,
    many_to_many: int = 0,
    live_unmatched: int = 0,
    historical_unmatched: int = 0,
    boundary_unmatched: int = 0,
    strict_interior_unmatched: int = 0,
    sequence_equal: int = 0,
    sequence_contradiction: int = 0,
    sequence_missing: int = 0,
    sequence_all_equal: Any = None,
    sequence_ambiguous_candidate_count: int = 0,
    sip_equal: int = 0,
    sip_mismatch: int = 0,
    sip_missing: int = 0,
    record_equal: int = 0,
    record_mismatch: int = 0,
    record_missing_live: int = 0,
    record_missing_historical: int = 0,
    record_missing_both: int = 0,
    record_comparison_count: int = 0,
    record_one_to_one_pair_count: Any = None,
    record_ambiguous_candidate_count: int = 0,
    contradictory_pairs: int = 0,
    collision_buckets: Sequence[Mapping[str, Any]] = (),
    live_collision_bucket_count: int = 0,
    historical_collision_bucket_count: int = 0,
    correction_field_count: int = 0,
    zero_correction_count: int = 0,
    nonzero_correction_count: int = 0,
    ambiguous_correction_count: int = 0,
) -> dict[str, Any]:
    copied_history = [deepcopy(dict(record)) for record in history]
    candidate_group_count = one_to_one + one_to_many + many_to_one + many_to_many
    all_sequence_equal = (
        sequence_equal if sequence_all_equal is None else sequence_all_equal
    )
    all_sequence_comparison_count = (
        all_sequence_equal + sequence_contradiction + sequence_missing
    )
    one_to_one_pair_count = (
        record_comparison_count
        if record_one_to_one_pair_count is None
        else record_one_to_one_pair_count
    )
    status_counts: dict[str, int] = {}
    for status, count in (
        ("EQUAL", record_equal),
        ("MISMATCH", record_mismatch),
        ("MISSING_LIVE", record_missing_live),
        ("MISSING_HISTORICAL", record_missing_historical),
        ("MISSING_BOTH", record_missing_both),
    ):
        if count:
            status_counts[status] = count
    return {
        "schema": REPORT_SCHEMA,
        "version": 1,
        "provider": PROVIDER,
        "symbol": SYMBOL,
        "status": "PARITY ANALYSIS COMPLETE",
        "analysis_performed": True,
        "parity_failure": False,
        "historical_availability": {
            "available": True,
            "reason": None,
            "requested_window": deepcopy(capture["market_time_window"]),
            "input_record_count": len(copied_history),
            "overlap_record_count": len(copied_history),
            "outside_or_missing_sip_record_count": 0,
            "observed_overlap_window": deepcopy(capture["market_time_window"]),
        },
        "live_capture": {
            "event_count": capture["event_count"],
            "capture_started_at_utc": capture["capture_started_at_utc"],
            "capture_ended_at_utc": capture["capture_ended_at_utc"],
            "market_time_window": deepcopy(capture["market_time_window"]),
        },
        "historical_overlap_evidence": [
            {
                "historical_rest_index": rest_index,
                "provider_record": record,
            }
            for rest_index, record in enumerate(copied_history)
        ],
        "identity_parity": {
            "candidate_exact_key_group_count": candidate_group_count,
            "candidate_pair_count": candidate_pair_count,
            "one_to_one_count": one_to_one,
            "one_to_many_count": one_to_many,
            "many_to_one_count": many_to_one,
            "many_to_many_count": many_to_many,
            "live_unmatched_count": live_unmatched,
            "historical_unmatched_count": historical_unmatched,
            "historical_unmatched_evidence": {
                "boundary_count": boundary_unmatched,
                "strict_interior_count": strict_interior_unmatched,
                "unknown_scope_count": 0,
            },
            "optional_trf_presence": {
                "live_present_count": capture["event_count"],
                "live_missing_count": 0,
                "historical_present_count": len(copied_history),
                "historical_missing_count": 0,
            },
            "missing_live_identity_components": [],
            "missing_historical_identity_components": [],
            "contradictory_record_evidence_count": contradictory_pairs,
        },
        "sequence_parity": {
            "candidate_pair_sequence_parity": {
                "comparison_count": (
                    all_sequence_comparison_count
                ),
                "equal_count": all_sequence_equal,
                "contradiction_count": sequence_contradiction,
                "missing_count": sequence_missing,
                "ambiguous_candidate_comparison_count": (
                    sequence_ambiguous_candidate_count
                ),
                "unambiguous_equal_count": sequence_equal,
                "unambiguous_contradiction_count": sequence_contradiction,
                "unambiguous_missing_count": sequence_missing,
            }
        },
        "sip_time_parity": {
            "comparison_count": sip_equal + sip_mismatch + sip_missing,
            "equal_count": sip_equal,
            "mismatch_count": sip_mismatch,
            "unavailable_count": sip_missing,
        },
        "record_parity": {
            "candidate_comparison_count": record_comparison_count,
            "one_to_one_pair_count": one_to_one_pair_count,
            "ambiguous_candidate_comparison_count": (
                record_ambiguous_candidate_count
            ),
            "asymmetric_pair_count": (
                record_missing_live + record_missing_historical
            ),
            "missing_required_pair_count": 0,
            "comparison_summary": {
                "equal_count": record_equal,
                "mismatch_count": record_mismatch,
                "missing_live_count": record_missing_live,
                "missing_historical_count": record_missing_historical,
                "missing_both_count": record_missing_both,
                "status_counts": status_counts,
            },
            "contradictory_pair_count": contradictory_pairs,
            "unambiguous_contradictory_pair_count": contradictory_pairs,
            "ambiguous_contradictory_pair_count": 0,
        },
        "same_millisecond_collisions": {
            "bucket_count": len(collision_buckets),
            "live_collision_bucket_count": live_collision_bucket_count,
            "historical_collision_bucket_count": historical_collision_bucket_count,
            "buckets": [deepcopy(dict(bucket)) for bucket in collision_buckets],
        },
        "corrections": {
            "records_with_correction_field_count": correction_field_count,
            "records_with_zero_correction_count": zero_correction_count,
            "records_with_nonzero_correction_count": nonzero_correction_count,
            "records_with_ambiguous_correction_count": ambiguous_correction_count,
        },
    }


def _set_saved_sequence_counts(
    report: dict[str, Any], *, equal: int, contradiction: int, missing: int
) -> None:
    summary = report["sequence_parity"]["candidate_pair_sequence_parity"]
    summary["comparison_count"] = equal + contradiction + missing
    summary["equal_count"] = equal
    summary["contradiction_count"] = contradiction
    summary["missing_count"] = missing
    summary["unambiguous_equal_count"] = equal
    summary["unambiguous_contradiction_count"] = contradiction
    summary["unambiguous_missing_count"] = missing


def _set_saved_record_counts(
    report: dict[str, Any], *, equal: int, mismatch: int, contradictory_pairs: int
) -> None:
    record = report["record_parity"]
    record["comparison_summary"]["equal_count"] = equal
    record["comparison_summary"]["mismatch_count"] = mismatch
    record["comparison_summary"]["status_counts"] = {
        name: count
        for name, count in (("EQUAL", equal), ("MISMATCH", mismatch))
        if count
    }
    record["contradictory_pair_count"] = contradictory_pairs
    record["unambiguous_contradictory_pair_count"] = contradictory_pairs
    report["identity_parity"][
        "contradictory_record_evidence_count"
    ] = contradictory_pairs


def _write_documents(
    root: Path,
    capture: Mapping[str, Any],
    report: Mapping[str, Any],
) -> tuple[Path, Path]:
    capture_path = root / "capture.json"
    report_path = root / "report.json"
    capture_path.write_text(
        json.dumps(capture, indent=2) + "\n", encoding="utf-8"
    )
    report_path.write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8"
    )
    return capture_path, report_path


if __name__ == "__main__":
    unittest.main()
