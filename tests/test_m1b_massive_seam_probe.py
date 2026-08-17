from __future__ import annotations

import asyncio
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from io import StringIO
import os
from pathlib import Path
import sys
import tempfile
from typing import Any, AsyncIterator, Mapping
import unittest
from unittest.mock import patch

from websockets.exceptions import InvalidURI


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core_shared.pipeline_factory import warm_boot_pipeline  # noqa: E402
from data_providers import (  # noqa: E402
    POLYGON_REST_MAX_PAGE_SIZE,
    PolygonHistoryClient,
    extract_polygon_trade_ticks,
)
from data_stream import (  # noqa: E402
    BaseTradeStreamer,
    HistoricalDataClient,
    PROVIDER_EVIDENCE_KEY,
    TickDeque,
)
from tools.m1b_massive_seam_probe import (  # noqa: E402
    CAPTURE_SCHEMA,
    CAPTURE_SCHEMA_VERSION,
    CaptureConsole,
    CaptureIdleTimeout,
    DEFAULT_CAPTURE_IDLE_TIMEOUT_SECONDS,
    HISTORICAL_OVERLAP_NOT_YET_AVAILABLE,
    MAX_CAPTURE_PROGRESS_UPDATES,
    PARITY_ANALYSIS_COMPLETE,
    SeamProbeError,
    build_parser,
    compare_capture,
    capture_massive_live,
    fetch_massive_history_window,
    load_capture_artifact,
    main,
    make_capture_artifact,
    run_capture_command,
    write_comparison_report,
    write_capture_artifact,
)


SIP_MS = 1_900_000_000_123
CAPTURE_STARTED_AT = "2030-03-17T14:30:00+00:00"
CAPTURE_ENDED_AT = "2030-03-17T14:30:01+00:00"


class M1BCaptureArtifactTests(unittest.TestCase):
    def test_capture_artifact_preserves_fifo_order_and_exact_records(self) -> None:
        records = [
            _live_record(trade_id="second", sequence=8),
            _live_record(trade_id="first", sequence=7),
        ]
        expected_records = deepcopy(records)

        artifact = _capture(records)

        self.assertEqual(artifact["schema"], CAPTURE_SCHEMA)
        self.assertEqual(artifact["version"], CAPTURE_SCHEMA_VERSION)
        self.assertEqual(artifact["event_count"], 2)
        self.assertEqual(
            [event["capture_index"] for event in artifact["events"]],
            [0, 1],
        )
        self.assertEqual(
            [event["provider_record"] for event in artifact["events"]],
            expected_records,
        )

        records[0]["unknown_provider_field"]["nested"].append("mutated")
        self.assertEqual(
            artifact["events"][0]["provider_record"],
            expected_records[0],
        )

    def test_capture_round_trip_retains_observed_order(self) -> None:
        artifact = _capture(
            [
                _live_record(trade_id="b", sequence=2),
                _live_record(trade_id="a", sequence=1),
            ]
        )

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            write_capture_artifact(artifact_path, artifact)
            loaded = load_capture_artifact(artifact_path)

        self.assertEqual(loaded, artifact)
        self.assertEqual(
            [event["provider_record"]["i"] for event in loaded["events"]],
            ["b", "a"],
        )

    def test_capture_writer_refuses_to_overwrite_saved_live_evidence(self) -> None:
        artifact = _capture([_live_record()])

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            write_capture_artifact(artifact_path, artifact)
            with self.assertRaisesRegex(SeamProbeError, "refusing to overwrite"):
                write_capture_artifact(artifact_path, artifact)


class M1BParityAnalysisTests(unittest.TestCase):
    def test_multiple_live_trades_in_one_millisecond_are_bucketed(self) -> None:
        report = _compare(
            [
                _live_record(trade_id="a", sequence=100),
                _live_record(trade_id="b", sequence=101),
            ],
            [
                _historical_record(
                    trade_id="a",
                    sequence=100,
                    sip_ns=SIP_MS * 1_000_000 + 100,
                ),
                _historical_record(
                    trade_id="b",
                    sequence=101,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        collisions = report["same_millisecond_collisions"]
        self.assertEqual(collisions["bucket_count"], 1)
        self.assertEqual(collisions["live_collision_bucket_count"], 1)
        self.assertEqual(collisions["buckets"][0]["live_trade_count"], 2)
        self.assertEqual(
            [
                entry["capture_index"]
                for entry in collisions["buckets"][0][
                    "live_capture_fifo_order"
                ]
            ],
            [0, 1],
        )

    def test_historical_nanoseconds_map_to_the_live_millisecond(self) -> None:
        report = _compare(
            [_live_record()],
            [
                _historical_record(
                    sip_ns=SIP_MS * 1_000_000 + 999_999
                )
            ],
        )

        sip_parity = report["sip_time_parity"]
        self.assertEqual(sip_parity["equal_count"], 1)
        comparison = sip_parity["comparisons"][0]
        self.assertEqual(comparison["historical_sip_milliseconds"], SIP_MS)
        self.assertEqual(comparison["result"], "EQUAL")

    def test_sequence_and_nanosecond_order_reproduce_fifo_order(self) -> None:
        report = _compare(
            [
                _live_record(trade_id="a", sequence=100),
                _live_record(trade_id="b", sequence=101),
            ],
            [
                _historical_record(
                    trade_id="a",
                    sequence=100,
                    sip_ns=SIP_MS * 1_000_000 + 100,
                ),
                _historical_record(
                    trade_id="b",
                    sequence=101,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        bucket = report["same_millisecond_collisions"]["buckets"][0]
        self.assertTrue(bucket["sip_nanosecond_order_matches_live"])
        self.assertTrue(bucket["historical_sequence_order_matches_live"])
        self.assertEqual(
            report["sequence_parity"]["candidate_pair_sequence_parity"][
                "equal_count"
            ],
            2,
        )

    def test_sequence_order_can_contradict_nanosecond_timestamp_order(self) -> None:
        report = _compare(
            [
                _live_record(trade_id="a", sequence=100),
                _live_record(trade_id="b", sequence=101),
            ],
            [
                _historical_record(
                    trade_id="a",
                    sequence=100,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
                _historical_record(
                    trade_id="b",
                    sequence=101,
                    sip_ns=SIP_MS * 1_000_000 + 100,
                ),
            ],
        )

        bucket = report["same_millisecond_collisions"]["buckets"][0]
        self.assertFalse(bucket["sip_nanosecond_order_matches_live"])
        self.assertTrue(bucket["historical_sequence_order_matches_live"])
        sip_sequence = report["sequence_parity"][
            "historical_sequence_in_sip_nanosecond_order"
        ]
        self.assertEqual(sip_sequence["decrease_count"], 1)
        self.assertTrue(sip_sequence["reset_like_behavior_observed"])

    def test_tied_clocks_and_duplicate_identity_cannot_reconstruct_fifo(self) -> None:
        tied_sip_ns = SIP_MS * 1_000_000 + 100
        report = _compare(
            [
                _live_record(trade_id="duplicate", sequence=100),
                _live_record(trade_id="duplicate", sequence=100),
            ],
            [
                _historical_record(
                    trade_id="duplicate",
                    sequence=100,
                    sip_ns=tied_sip_ns,
                ),
                _historical_record(
                    trade_id="duplicate",
                    sequence=100,
                    sip_ns=tied_sip_ns,
                ),
            ],
        )

        bucket = report["same_millisecond_collisions"]["buckets"][0]
        self.assertTrue(bucket["sip_nanosecond_ties"])
        self.assertTrue(bucket["historical_sequence_ties"])
        self.assertTrue(bucket["live_q_ties"])
        self.assertEqual(
            bucket["duplicate_candidate_identities"],
            {"live": True, "historical": True},
        )
        self.assertIsNone(bucket["sip_nanosecond_order_matches_live"])
        self.assertIsNone(bucket["historical_sequence_order_matches_live"])
        self.assertTrue(bucket["ordering_ambiguity_reasons"])
        self.assertEqual(
            bucket["observed_order_reproducibility"]["classification"],
            "UNRESOLVED",
        )

        whole = report["sequence_parity"]["whole_overlap_order_reproduction"]
        self.assertTrue(whole["sip_nanosecond_ties"])
        self.assertTrue(whole["historical_sequence_ties"])
        self.assertEqual(
            whole["duplicate_candidate_identities"],
            {"live": True, "historical": True},
        )
        self.assertIsNone(whole["sip_nanosecond_order_matches_live"])
        self.assertIsNone(whole["historical_sequence_order_matches_live"])
        self.assertEqual(whole["classification"], "UNRESOLVED")

    def test_one_matching_clock_with_missing_sequence_remains_unresolved(self) -> None:
        report = _compare(
            [
                _live_record(
                    trade_id="a",
                    include_sequence=False,
                ),
                _live_record(
                    trade_id="b",
                    include_sequence=False,
                ),
            ],
            [
                _historical_record(
                    trade_id="a",
                    include_sequence=False,
                    sip_ns=SIP_MS * 1_000_000 + 100,
                ),
                _historical_record(
                    trade_id="b",
                    include_sequence=False,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        bucket = report["same_millisecond_collisions"]["buckets"][0]
        self.assertTrue(bucket["sip_nanosecond_order_matches_live"])
        self.assertIsNone(bucket["historical_sequence_order_matches_live"])
        self.assertEqual(
            bucket["observed_order_reproducibility"]["classification"],
            "UNRESOLVED",
        )
        whole = report["sequence_parity"]["whole_overlap_order_reproduction"]
        self.assertTrue(whole["sip_nanosecond_order_matches_live"])
        self.assertIsNone(whole["historical_sequence_order_matches_live"])
        self.assertEqual(whole["classification"], "UNRESOLVED")

    def test_missing_live_sequence_remains_missing(self) -> None:
        report = _compare(
            [_live_record(include_sequence=False)],
            [_historical_record(sequence=100)],
        )

        live_summary = report["sequence_parity"]["live_q"]
        pair_summary = report["sequence_parity"][
            "candidate_pair_sequence_parity"
        ]
        self.assertEqual(live_summary["present_count"], 0)
        self.assertEqual(live_summary["missing_count"], 1)
        self.assertEqual(live_summary["presence_rate"], 0.0)
        self.assertEqual(pair_summary["missing_count"], 1)
        self.assertFalse(
            pair_summary["comparisons"][0]["live_q"]["present"]
        )
        self.assertEqual(
            report["classifications"][0]["classification"],
            "UNRESOLVED",
        )

    def test_missing_historical_sequence_remains_missing(self) -> None:
        report = _compare(
            [_live_record(sequence=100)],
            [_historical_record(include_sequence=False)],
        )

        historical_summary = report["sequence_parity"][
            "historical_sequence_in_rest_order"
        ]
        pair_summary = report["sequence_parity"][
            "candidate_pair_sequence_parity"
        ]
        self.assertEqual(historical_summary["present_count"], 0)
        self.assertEqual(historical_summary["missing_count"], 1)
        self.assertEqual(pair_summary["missing_count"], 1)
        self.assertFalse(
            pair_summary["comparisons"][0][
                "historical_sequence_number"
            ]["present"]
        )
        self.assertEqual(
            report["classifications"][0]["classification"],
            "UNRESOLVED",
        )

    def test_incomplete_sequence_evidence_never_claims_present_only_monotonicity(
        self,
    ) -> None:
        live_records = [
            _live_record(trade_id="a", sequence=100),
            _live_record(trade_id="b", include_sequence=False),
            _live_record(trade_id="c", sequence="101"),
            _live_record(trade_id="d", sequence=102),
        ]
        historical_records = [
            _historical_record(
                trade_id="a",
                sequence=100,
                sip_ns=SIP_MS * 1_000_000 + 100,
            ),
            _historical_record(
                trade_id="b",
                sequence="101",
                sip_ns=SIP_MS * 1_000_000 + 200,
            ),
            _historical_record(
                trade_id="c",
                include_sequence=False,
                sip_ns=SIP_MS * 1_000_000 + 300,
            ),
            _historical_record(
                trade_id="d",
                sequence=102,
                sip_ns=SIP_MS * 1_000_000 + 400,
            ),
        ]

        report = _compare(live_records, historical_records)
        summaries = {
            "live": report["sequence_parity"]["live_q"],
            "historical_rest": report["sequence_parity"][
                "historical_sequence_in_rest_order"
            ],
            "historical_sip": report["sequence_parity"][
                "historical_sequence_in_sip_nanosecond_order"
            ],
        }

        for name, summary in summaries.items():
            with self.subTest(summary=name):
                self.assertFalse(summary["complete_integer_evidence"])
                self.assertEqual(summary["missing_count"], 1)
                self.assertEqual(len(summary["noninteger_values"]), 1)
                self.assertIsNone(summary["numeric_nondecreasing"])
                self.assertIsNone(summary["numeric_strictly_increasing"])

    def test_sequence_gap_is_reported_without_inventing_values(self) -> None:
        report = _compare(
            [
                _live_record(trade_id="a", sequence=100),
                _live_record(trade_id="b", sequence=103),
            ],
            [
                _historical_record(trade_id="a", sequence=100),
                _historical_record(
                    trade_id="b",
                    sequence=103,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        live_summary = report["sequence_parity"]["live_q"]
        self.assertEqual(live_summary["gap_count"], 1)
        self.assertEqual(live_summary["gaps"][0]["gap_size"], 2)
        self.assertEqual(
            [value["value"] for value in live_summary["observed_values"]],
            [100, 103],
        )

    def test_duplicate_sequences_and_cross_seen_proportions_are_reported(
        self,
    ) -> None:
        report = _compare(
            [
                _live_record(trade_id="a", sequence=100),
                _live_record(trade_id="b", sequence=100),
            ],
            [
                _historical_record(trade_id="a", sequence=100),
                _historical_record(
                    trade_id="b",
                    sequence=101,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        sequence = report["sequence_parity"]
        self.assertEqual(sequence["live_q"]["duplicate_values"][0]["count"], 2)
        self.assertEqual(
            sequence["cross_seen"][
                "live_q_observed_historically_proportion"
            ],
            1.0,
        )
        self.assertEqual(
            sequence["cross_seen"][
                "historical_sequence_observed_live_proportion"
            ],
            0.5,
        )

    def test_sequence_decrease_is_labeled_reset_like_not_explained(self) -> None:
        report = _compare(
            [
                _live_record(trade_id="a", sequence=100),
                _live_record(trade_id="b", sequence=5),
            ],
            [
                _historical_record(trade_id="a", sequence=100),
                _historical_record(
                    trade_id="b",
                    sequence=5,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        live_summary = report["sequence_parity"]["live_q"]
        self.assertEqual(live_summary["decrease_count"], 1)
        self.assertTrue(live_summary["reset_like_behavior_observed"])
        self.assertTrue(live_summary["decreases"][0]["reset_like"])
        self.assertEqual(live_summary["decreases"][0]["delta"], -95)

    def test_duplicate_trade_id_is_scoped_by_exchange(self) -> None:
        report = _compare(
            [
                _live_record(trade_id="duplicate", exchange=4, sequence=1),
                _live_record(trade_id="duplicate", exchange=7, sequence=2),
            ],
            [
                _historical_record(
                    trade_id="duplicate", exchange=4, sequence=1
                ),
                _historical_record(
                    trade_id="duplicate",
                    exchange=7,
                    sequence=2,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        identity = report["identity_parity"]
        self.assertEqual(identity["candidate_exact_key_group_count"], 2)
        self.assertEqual(identity["one_to_one_count"], 2)
        self.assertEqual(identity["one_to_many_count"], 0)
        self.assertEqual(identity["many_to_one_count"], 0)

    def test_missing_identity_components_remain_explicit(self) -> None:
        live = _live_record()
        historical = _historical_record()
        del live["x"]
        del historical["id"]

        report = _compare([live], [historical])

        identity = report["identity_parity"]
        self.assertEqual(
            identity["missing_live_identity_components"],
            [{"capture_index": 0, "missing_required_fields": ["x"]}],
        )
        self.assertEqual(
            identity["missing_historical_identity_components"],
            [{"rest_index": 0, "missing_required_fields": ["id"]}],
        )
        self.assertEqual(identity["candidate_exact_key_group_count"], 0)

    def test_unmatched_history_at_capture_boundary_remains_unresolved(self) -> None:
        report = _compare(
            [_live_record(trade_id="matched")],
            [
                _historical_record(trade_id="matched"),
                _historical_record(
                    trade_id="boundary-extra",
                    sequence=101,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        evidence = report["identity_parity"]["historical_unmatched_evidence"]
        self.assertEqual(evidence["boundary_count"], 1)
        self.assertEqual(evidence["strict_interior_count"], 0)
        self.assertEqual(
            evidence["boundary_records"][0]["historical_rest_index"],
            1,
        )
        self.assertEqual(
            evidence["boundary_records"][0]["sip_millisecond"],
            SIP_MS,
        )
        self.assertEqual(
            report["classifications"][1]["classification"],
            "UNRESOLVED",
        )
        self.assertEqual(
            report["classifications"][4]["classification"],
            "UNRESOLVED",
        )
        self.assertFalse(report["parity_failure"])

    def test_unmatched_history_strictly_inside_capture_window_is_contradicted(
        self,
    ) -> None:
        report = _compare(
            [
                _live_record(
                    trade_id="start",
                    sip_ms=SIP_MS,
                    sequence=100,
                ),
                _live_record(
                    trade_id="end",
                    sip_ms=SIP_MS + 2,
                    sequence=102,
                ),
            ],
            [
                _historical_record(
                    trade_id="start",
                    sip_ns=SIP_MS * 1_000_000 + 100,
                    sequence=100,
                ),
                _historical_record(
                    trade_id="interior-extra",
                    sip_ns=(SIP_MS + 1) * 1_000_000 + 100,
                    sequence=101,
                ),
                _historical_record(
                    trade_id="end",
                    sip_ns=(SIP_MS + 2) * 1_000_000 + 100,
                    sequence=102,
                ),
            ],
        )

        evidence = report["identity_parity"]["historical_unmatched_evidence"]
        self.assertEqual(evidence["boundary_count"], 0)
        self.assertEqual(evidence["strict_interior_count"], 1)
        self.assertEqual(
            evidence["strict_interior_records"][0]["historical_rest_index"],
            1,
        )
        self.assertEqual(
            evidence["strict_interior_records"][0]["sip_millisecond"],
            SIP_MS + 1,
        )
        self.assertEqual(
            report["classifications"][1]["classification"],
            "CONTRADICTED",
        )
        self.assertEqual(
            report["classifications"][4]["classification"],
            "CONTRADICTED",
        )
        self.assertTrue(report["parity_failure"])

    def test_decreasing_live_clock_makes_numeric_interior_unmatched_scope_unknown(
        self,
    ) -> None:
        report = _compare(
            [
                _live_record(
                    trade_id="first",
                    sip_ms=SIP_MS,
                    sequence=100,
                ),
                _live_record(
                    trade_id="second",
                    sip_ms=SIP_MS + 2,
                    sequence=102,
                ),
                _live_record(
                    trade_id="third-after-clock-decrease",
                    sip_ms=SIP_MS - 1,
                    sequence=99,
                ),
            ],
            [
                _historical_record(
                    trade_id="first",
                    sip_ns=SIP_MS * 1_000_000 + 100,
                    sequence=100,
                ),
                _historical_record(
                    trade_id="second",
                    sip_ns=(SIP_MS + 2) * 1_000_000 + 100,
                    sequence=102,
                ),
                _historical_record(
                    trade_id="third-after-clock-decrease",
                    sip_ns=(SIP_MS - 1) * 1_000_000 + 100,
                    sequence=99,
                ),
                _historical_record(
                    trade_id="numerically-interior-but-causally-unknown",
                    sip_ns=(SIP_MS + 1) * 1_000_000 + 100,
                    sequence=101,
                ),
            ],
        )

        evidence = report["identity_parity"]["historical_unmatched_evidence"]
        gate = evidence["strict_interior_contradiction_gate"]
        self.assertFalse(gate["open"])
        self.assertEqual(
            gate["live_t_vs_capture_index"]["decrease_count"],
            1,
        )
        self.assertEqual(evidence["strict_interior_count"], 0)
        self.assertEqual(evidence["unknown_scope_count"], 1)
        self.assertEqual(
            evidence["unknown_scope_records"][0]["historical_rest_index"],
            3,
        )
        self.assertEqual(
            evidence["unknown_scope_records"][0]["sip_millisecond"],
            SIP_MS + 1,
        )
        self.assertEqual(
            report["classifications"][1]["classification"],
            "UNRESOLVED",
        )
        self.assertEqual(
            report["classifications"][4]["classification"],
            "UNRESOLVED",
        )
        self.assertFalse(report["parity_failure"])

    def test_candidate_identity_respects_trf_scope(self) -> None:
        report = _compare(
            [
                _live_record(
                    trade_id="duplicate", trf_id=201, sequence=1
                ),
                _live_record(
                    trade_id="duplicate", trf_id=202, sequence=2
                ),
            ],
            [
                _historical_record(
                    trade_id="duplicate", trf_id=201, sequence=1
                ),
                _historical_record(
                    trade_id="duplicate",
                    trf_id=202,
                    sequence=2,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        identity = report["identity_parity"]
        self.assertEqual(identity["candidate_exact_key_group_count"], 2)
        self.assertEqual(identity["one_to_one_count"], 2)
        self.assertEqual(
            identity["optional_trf_presence"],
            {
                "live_present_count": 2,
                "live_missing_count": 0,
                "historical_present_count": 2,
                "historical_missing_count": 0,
            },
        )

    def test_one_live_to_many_historical_identity_collision_is_reported(
        self,
    ) -> None:
        report = _compare(
            [_live_record()],
            [
                _historical_record(sip_ns=SIP_MS * 1_000_000 + 100),
                _historical_record(sip_ns=SIP_MS * 1_000_000 + 200),
            ],
        )

        identity = report["identity_parity"]
        self.assertEqual(identity["one_to_many_count"], 1)
        self.assertEqual(identity["one_to_one_count"], 0)
        self.assertEqual(
            identity["matched_groups"][0]["relationship"],
            "one_to_many",
        )
        self.assertEqual(
            identity["matched_groups"][0]["historical_rest_indices"],
            [0, 1],
        )

    def test_many_live_to_one_historical_identity_collision_is_reported(
        self,
    ) -> None:
        report = _compare(
            [_live_record(sequence=1), _live_record(sequence=2)],
            [_historical_record(sequence=1)],
        )

        identity = report["identity_parity"]
        self.assertEqual(identity["many_to_one_count"], 1)
        self.assertEqual(identity["one_to_one_count"], 0)
        self.assertEqual(
            identity["matched_groups"][0]["relationship"],
            "many_to_one",
        )

    def test_one_to_many_group_surfaces_contradictory_candidates_without_pairing_policy(
        self,
    ) -> None:
        report = _compare(
            [_live_record(price=500.25)],
            [
                _historical_record(
                    price=500.25,
                    sip_ns=SIP_MS * 1_000_000 + 100,
                ),
                _historical_record(
                    price=500.75,
                    sip_ns=SIP_MS * 1_000_000 + 200,
                ),
            ],
        )

        identity = report["identity_parity"]
        records = report["record_parity"]["records"]
        self.assertEqual(identity["one_to_many_count"], 1)
        self.assertEqual(identity["contradictory_record_evidence_count"], 1)
        self.assertEqual(len(records), 2)
        self.assertTrue(
            all(record["identity_relationship"] == "one_to_many" for record in records)
        )
        self.assertTrue(all(record["ambiguous_identity_match"] for record in records))
        self.assertEqual(
            [record["fields"]["price"]["result"] for record in records],
            ["EQUAL", "MISMATCH"],
        )
        self.assertEqual(report["record_parity"]["one_to_one_pair_count"], 0)

    def test_many_to_one_group_surfaces_contradictory_candidates_without_pairing_policy(
        self,
    ) -> None:
        report = _compare(
            [
                _live_record(price=500.25, sequence=100),
                _live_record(price=500.75, sequence=101),
            ],
            [_historical_record(price=500.25, sequence=100)],
        )

        identity = report["identity_parity"]
        records = report["record_parity"]["records"]
        self.assertEqual(identity["many_to_one_count"], 1)
        self.assertEqual(identity["contradictory_record_evidence_count"], 1)
        self.assertEqual(len(records), 2)
        self.assertTrue(
            all(record["identity_relationship"] == "many_to_one" for record in records)
        )
        self.assertTrue(all(record["ambiguous_identity_match"] for record in records))
        self.assertEqual(
            [record["fields"]["price"]["result"] for record in records],
            ["EQUAL", "MISMATCH"],
        )
        self.assertEqual(report["record_parity"]["one_to_one_pair_count"], 0)

    def test_identity_match_with_price_mismatch_is_contradictory(self) -> None:
        report = _compare(
            [_live_record(price=500.25)],
            [_historical_record(price=500.75)],
        )

        identity = report["identity_parity"]
        record = report["record_parity"]["records"][0]
        self.assertEqual(identity["contradictory_record_evidence_count"], 1)
        self.assertEqual(record["fields"]["price"]["result"], "MISMATCH")
        self.assertIn("price", record["mismatch_fields"])
        self.assertTrue(report["parity_failure"])

    def test_identity_match_with_size_mismatch_is_contradictory(self) -> None:
        report = _compare(
            [_live_record(size=10)],
            [_historical_record(size=11)],
        )

        identity = report["identity_parity"]
        record = report["record_parity"]["records"][0]
        self.assertEqual(identity["contradictory_record_evidence_count"], 1)
        self.assertEqual(record["fields"]["size"]["result"], "MISMATCH")
        self.assertIn("size", record["mismatch_fields"])

    def test_candidate_identity_can_have_sip_millisecond_mismatch(self) -> None:
        report = _compare(
            [
                _live_record(trade_id="matched", sip_ms=SIP_MS),
                _live_record(
                    trade_id="window-extension",
                    sip_ms=SIP_MS + 1,
                    sequence=101,
                ),
            ],
            [
                _historical_record(
                    trade_id="matched",
                    sip_ns=(SIP_MS + 1) * 1_000_000 + 100,
                )
            ],
        )

        sip_parity = report["sip_time_parity"]
        self.assertEqual(sip_parity["mismatch_count"], 1)
        self.assertEqual(sip_parity["comparisons"][0]["result"], "MISMATCH")
        self.assertFalse(
            sip_parity["timestamp_equality_is_identity_proof"]
        )

    def test_global_live_clock_ties_and_decreases_follow_capture_index(self) -> None:
        report = _compare(
            [
                _live_record(
                    trade_id="later-first",
                    sip_ms=SIP_MS + 1,
                    sequence=1,
                ),
                _live_record(
                    trade_id="earlier-second",
                    sip_ms=SIP_MS,
                    sequence=2,
                ),
                _live_record(
                    trade_id="same-earlier-third",
                    sip_ms=SIP_MS,
                    sequence=3,
                ),
            ],
            [
                _historical_record(
                    trade_id="later-first",
                    sip_ns=(SIP_MS + 1) * 1_000_000 + 100,
                    sequence=1,
                ),
                _historical_record(
                    trade_id="earlier-second",
                    sip_ns=SIP_MS * 1_000_000 + 100,
                    sequence=2,
                ),
                _historical_record(
                    trade_id="same-earlier-third",
                    sip_ns=SIP_MS * 1_000_000 + 200,
                    sequence=3,
                ),
            ],
        )

        live_clock = report["sip_time_parity"]["live_t_vs_capture_index"]
        self.assertEqual(live_clock["decrease_count"], 1)
        self.assertEqual(live_clock["decreases"][0]["delta"], -1)
        self.assertEqual(live_clock["tie_count"], 1)
        self.assertEqual(live_clock["ties"][0]["value"], SIP_MS)
        self.assertFalse(live_clock["numeric_nondecreasing"])
        self.assertFalse(live_clock["numeric_strictly_increasing"])

    def test_native_condition_arrays_compare_equal(self) -> None:
        report = _compare(
            [_live_record(conditions=[12, 37])],
            [_historical_record(conditions=[12, 37])],
        )

        conditions = report["record_parity"]["records"][0]["fields"][
            "conditions"
        ]
        self.assertEqual(conditions["result"], "EQUAL")
        self.assertEqual(conditions["live"]["type"], "array")
        self.assertEqual(conditions["historical"]["type"], "array")
        self.assertEqual(conditions["live"]["value"], [12, 37])

    def test_condition_representation_mismatch_is_not_coerced(self) -> None:
        report = _compare(
            [_live_record(conditions=[12])],
            [_historical_record(conditions=12)],
        )

        conditions = report["record_parity"]["records"][0]["fields"][
            "conditions"
        ]
        self.assertEqual(
            conditions["result"], "VALUE_AND_REPRESENTATION_MISMATCH"
        )
        self.assertEqual(conditions["live"]["type"], "array")
        self.assertEqual(conditions["live"]["value"], [12])
        self.assertEqual(conditions["historical"]["type"], "integer")
        self.assertEqual(conditions["historical"]["value"], 12)

    def test_nested_condition_element_type_mismatch_is_not_equal(self) -> None:
        report = _compare(
            [_live_record(conditions=[12])],
            [_historical_record(conditions=[12.0])],
        )

        conditions = report["record_parity"]["records"][0]["fields"][
            "conditions"
        ]
        self.assertEqual(conditions["result"], "REPRESENTATION_MISMATCH")
        self.assertEqual(conditions["live"]["value"], [12])
        self.assertEqual(conditions["historical"]["value"], [12.0])
        self.assertTrue(report["parity_failure"])

    def test_missing_optional_metadata_remains_explicitly_missing(self) -> None:
        live = _live_record(
            include_conditions=False,
            include_optional_metadata=False,
        )
        historical = _historical_record(
            include_conditions=False,
            include_optional_metadata=False,
        )
        report = _compare([live], [historical])

        fields = report["record_parity"]["records"][0]["fields"]
        for field_name in (
            "decimal_size",
            "conditions",
            "trf",
            "tape",
            "participant_timestamp",
            "trf_timestamp",
        ):
            with self.subTest(field=field_name):
                self.assertEqual(fields[field_name]["result"], "MISSING_BOTH")
                self.assertFalse(fields[field_name]["live"]["present"])
                self.assertFalse(fields[field_name]["historical"]["present"])
        self.assertNotIn("c", live)
        self.assertNotIn("conditions", historical)
        self.assertFalse(report["parity_failure"])
        self.assertEqual(
            report["classifications"][4]["classification"],
            "OBSERVED BUT NOT DOCUMENTED",
        )

    def test_missing_required_parity_field_leaves_event_state_unresolved(
        self,
    ) -> None:
        live = _live_record()
        del live["p"]

        report = _compare([live], [_historical_record()])

        price = report["record_parity"]["records"][0]["fields"]["price"]
        self.assertEqual(price["result"], "MISSING_LIVE")
        self.assertEqual(
            report["classifications"][4]["assumption"],
            "REST represents the same event state observed live",
        )
        self.assertEqual(
            report["classifications"][4]["classification"],
            "UNRESOLVED",
        )

    def test_asymmetric_optional_field_leaves_event_state_unresolved(
        self,
    ) -> None:
        report = _compare(
            [_live_record(include_conditions=False)],
            [_historical_record(conditions=[12, 37])],
        )

        conditions = report["record_parity"]["records"][0]["fields"][
            "conditions"
        ]
        self.assertEqual(conditions["result"], "MISSING_LIVE")
        self.assertEqual(
            report["classifications"][4]["classification"],
            "UNRESOLVED",
        )

    def test_historical_correction_record_is_surfaced(self) -> None:
        report = _compare(
            [_live_record(price=500.25)],
            [_historical_record(price=500.75, correction=2)],
        )

        corrections = report["corrections"]
        self.assertEqual(corrections["records_with_correction_field_count"], 1)
        self.assertEqual(corrections["records_with_nonzero_correction_count"], 1)
        self.assertEqual(
            corrections["records"][0]["correction"],
            {
                "type": "integer",
                "type_signature": "integer",
                "value": 2,
            },
        )
        self.assertEqual(
            corrections["records"][0]["matched_record_mismatch_fields"],
            ["price"],
        )
        self.assertEqual(
            corrections["point_in_time_live_state_equivalence"][
                "classification"
            ],
            "UNRESOLVED",
        )
        self.assertEqual(
            report["classifications"][4]["classification"],
            "CONTRADICTED",
        )

    def test_zero_correction_is_surfaced_without_downgrading_matching_state(
        self,
    ) -> None:
        report = _compare(
            [_live_record()],
            [_historical_record(correction=0)],
        )

        corrections = report["corrections"]
        self.assertEqual(corrections["records_with_correction_field_count"], 1)
        self.assertEqual(corrections["records_with_nonzero_correction_count"], 0)
        self.assertEqual(
            corrections["records"][0]["correction"],
            {
                "type": "integer",
                "type_signature": "integer",
                "value": 0,
            },
        )
        self.assertEqual(
            report["classifications"][4]["classification"],
            "OBSERVED BUT NOT DOCUMENTED",
        )

    def test_nonzero_correction_downgrades_otherwise_matching_state(self) -> None:
        report = _compare(
            [_live_record()],
            [_historical_record(correction=2)],
        )

        self.assertEqual(
            report["corrections"]["records_with_nonzero_correction_count"],
            1,
        )
        self.assertEqual(
            report["record_parity"]["contradictory_pair_count"],
            0,
        )
        self.assertEqual(
            report["classifications"][4]["classification"],
            "UNRESOLVED",
        )

    def test_unknown_historical_fields_survive_in_bounded_overlap_evidence(
        self,
    ) -> None:
        historical = _historical_record()
        historical["future_native_field"] = {
            "nested": ["preserved", 7],
            "flag": False,
        }
        expected = deepcopy(historical)

        report = _compare([_live_record()], [historical])

        self.assertEqual(
            report["historical_overlap_evidence"],
            [
                {
                    "historical_rest_index": 0,
                    "provider_record": expected,
                }
            ],
        )
        historical["future_native_field"]["nested"].append("mutated")
        self.assertEqual(
            report["historical_overlap_evidence"][0]["provider_record"],
            expected,
        )

    def test_historical_unavailability_is_not_a_parity_failure(self) -> None:
        capture = _capture([_live_record()])

        unavailable = compare_capture(capture, [])
        mismatch = compare_capture(
            capture,
            [_historical_record(price=999.0)],
        )

        self.assertEqual(
            unavailable["status"],
            HISTORICAL_OVERLAP_NOT_YET_AVAILABLE,
        )
        self.assertFalse(unavailable["analysis_performed"])
        self.assertFalse(unavailable["parity_failure"])
        self.assertFalse(unavailable["historical_availability"]["available"])
        self.assertEqual(mismatch["status"], PARITY_ANALYSIS_COMPLETE)
        self.assertTrue(mismatch["analysis_performed"])
        self.assertTrue(mismatch["parity_failure"])

    def test_no_candidate_sequence_pair_is_unresolved_not_documented(
        self,
    ) -> None:
        report = _compare(
            [_live_record(trade_id="live-only", sequence=100)],
            [_historical_record(trade_id="history-only", sequence=100)],
        )

        pair_sequence = report["sequence_parity"][
            "candidate_pair_sequence_parity"
        ]
        self.assertEqual(pair_sequence["comparison_count"], 0)
        self.assertEqual(
            report["classifications"][0]["assumption"],
            "live q corresponds to REST sequence_number",
        )
        self.assertEqual(
            report["classifications"][0]["classification"],
            "UNRESOLVED",
        )

    def test_same_capture_and_history_fixture_is_deterministic(self) -> None:
        live_records = [
            _live_record(trade_id="a", sequence=100),
            _live_record(trade_id="b", sequence=101),
        ]
        historical_records = [
            _historical_record(trade_id="a", sequence=100),
            _historical_record(
                trade_id="b",
                sequence=101,
                sip_ns=SIP_MS * 1_000_000 + 200,
            ),
        ]
        capture = _capture(live_records)
        expected_capture = deepcopy(capture)
        expected_history = deepcopy(historical_records)

        first = compare_capture(capture, historical_records)
        second = compare_capture(capture, historical_records)

        self.assertEqual(first, second)
        self.assertEqual(capture, expected_capture)
        self.assertEqual(historical_records, expected_history)

    def test_comparison_report_writer_refuses_to_overwrite_report(self) -> None:
        report = _compare([_live_record()], [_historical_record()])

        with tempfile.TemporaryDirectory() as temporary_directory:
            report_path = Path(temporary_directory) / "report.json"
            write_comparison_report(report_path, report)
            with self.assertRaisesRegex(SeamProbeError, "refusing to overwrite"):
                write_comparison_report(report_path, report)

    def test_every_assumption_uses_exact_evidence_classification_vocabulary(
        self,
    ) -> None:
        report = _compare([_live_record()], [_historical_record()])
        allowed = {
            "SUFFICIENTLY SUPPORTED",
            "OBSERVED BUT NOT DOCUMENTED",
            "DOCUMENTED BUT NOT EMPIRICALLY VERIFIED",
            "CONTRADICTED",
            "UNRESOLVED",
        }

        self.assertEqual(len(report["classifications"]), 6)
        self.assertTrue(
            all(
                finding["classification"] in allowed
                for finding in report["classifications"]
            )
        )
        self.assertEqual(
            report["classifications"][-1]["assumption"],
            "a seam deduplication identity can be formed safely",
        )
        self.assertEqual(
            report["classifications"][-1]["classification"],
            "UNRESOLVED",
        )


class M1BOperationalBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_injected_live_adapter_preserves_fifo_filters_status_and_cleans_up(
        self,
    ) -> None:
        second = _live_record(trade_id="second", sequence=2)
        first = _live_record(trade_id="first", sequence=1)
        ignored_after_bound = _live_record(trade_id="ignored", sequence=3)
        streamer = _FakeMassiveStreamer(
            [
                [
                    {"ev": "status", "status": "auth_success"},
                    second,
                ],
                [first, ignored_after_bound],
            ]
        )

        artifact = await capture_massive_live(
            "QQQ",
            2,
            streamer=streamer,
        )

        self.assertEqual(
            streamer.commands,
            ["connect", "authenticate", "subscribe:QQQ", "disconnect"],
        )
        self.assertTrue(streamer.cleaned_up)
        self.assertEqual(artifact["event_count"], 2)
        self.assertEqual(
            [
                event["provider_record"]["i"]
                for event in artifact["events"]
            ],
            ["second", "first"],
        )
        self.assertTrue(
            all(
                event["provider_record"]["ev"] == "T"
                for event in artifact["events"]
            )
        )

    async def test_injected_polygon_client_fetches_exact_ns_window_and_pages(
        self,
    ) -> None:
        start_ms = SIP_MS
        end_ms = SIP_MS + 1
        first_returned = _historical_record(
            trade_id="rest-second-by-time",
            sip_ns=start_ms * 1_000_000 + 900,
        )
        first_returned["future_native_field"] = {"nested": ["kept"]}
        second_returned = _historical_record(
            trade_id="rest-first-by-time",
            sip_ns=start_ms * 1_000_000 + 100,
            sequence=101,
        )
        final_returned = _historical_record(
            trade_id="next-ms",
            sip_ns=end_ms * 1_000_000 + 100,
            sequence=102,
        )
        session_factory = _ProbeSessionFactory(
            pages={
                None: _ProbeResponse(
                    200,
                    {
                        "results": [first_returned, second_returned],
                        "next_url": (
                            "https://api.polygon.io/v3/trades/QQQ"
                            "?cursor=page-two"
                        ),
                    },
                ),
                "page-two": _ProbeResponse(
                    200,
                    {"results": [final_returned]},
                ),
            }
        )
        client = PolygonHistoryClient(
            api_key="offline-test-key",
            session_factory=session_factory,
        )

        result = await fetch_massive_history_window(
            "QQQ",
            start_ms,
            end_ms,
            client=client,
        )

        self.assertTrue(result["available"])
        self.assertEqual(result["page_count"], 2)
        self.assertTrue(result["pagination_exhausted"])
        self.assertEqual(
            [record["id"] for record in result["records"]],
            ["rest-second-by-time", "rest-first-by-time", "next-ms"],
        )
        self.assertEqual(
            result["records"][0]["future_native_field"],
            {"nested": ["kept"]},
        )
        first_request = session_factory.requests[0]
        self.assertTrue(first_request["url"].endswith("/v3/trades/QQQ"))
        self.assertEqual(
            first_request["params"],
            {
                "apiKey": "offline-test-key",
                "timestamp.gte": start_ms * 1_000_000,
                "timestamp.lt": (end_ms + 1) * 1_000_000,
                "order": "asc",
                "sort": "timestamp",
                "limit": POLYGON_REST_MAX_PAGE_SIZE,
            },
        )
        self.assertEqual(
            session_factory.requests[1]["params"],
            {"apiKey": "offline-test-key", "cursor": "page-two"},
        )

    async def test_injected_polygon_client_reports_window_unavailable(self) -> None:
        session_factory = _ProbeSessionFactory(
            pages={None: _ProbeResponse(200, {"results": []})}
        )
        client = PolygonHistoryClient(
            api_key="offline-test-key",
            session_factory=session_factory,
        )

        result = await fetch_massive_history_window(
            "QQQ",
            SIP_MS,
            SIP_MS + 1,
            client=client,
        )

        self.assertFalse(result["available"])
        self.assertTrue(result["pagination_exhausted"])
        self.assertEqual(result["records"], [])
        self.assertIn("no integer SIP timestamps", result["reason"])


class M1BCaptureRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_startup_statuses_and_completed_artifact_are_safe_and_observed(
        self,
    ) -> None:
        trade = _live_record(trade_id="only-trade", sequence=41)
        streamer = _FakeMassiveStreamer(
            [
                [
                    {
                        "ev": "status",
                        "status": "connected",
                        "message": "Connected Successfully",
                    },
                    {
                        "ev": "status",
                        "status": "auth_success",
                        "message": "authenticated",
                    },
                    {
                        "ev": "status",
                        "status": "success",
                        "message": "subscribed to: T.QQQ",
                    },
                    trade,
                ]
            ]
        )
        streamer.websocket_url = "wss://delayed.massive.com/stocks"
        output = StringIO()

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            artifact = await run_capture_command(
                "QQQ",
                1,
                artifact_path,
                streamer=streamer,
                output_stream=output,
            )
            saved = load_capture_artifact(artifact_path)

        rendered = output.getvalue()
        self.assertIn("M1B Massive seam capture\n", rendered)
        self.assertIn("Symbol: QQQ\n", rendered)
        self.assertIn("Target: 1 trades\n", rendered)
        self.assertIn("Feed: wss://delayed.massive.com/stocks\n", rendered)
        self.assertIn("Artifact is written only after a complete capture.\n", rendered)
        self.assertIn("Connected.\n", rendered)
        self.assertIn("Authentication successful.\n", rendered)
        self.assertIn("Subscribed to T.QQQ.\n", rendered)
        self.assertIn("Waiting for trades...\n", rendered)
        self.assertEqual(saved, artifact)
        self.assertEqual(saved["event_count"], 1)
        self.assertEqual(saved["events"][0]["provider_record"], trade)
        self.assertNotIn("status", saved["events"][0]["provider_record"])
        self.assertTrue(streamer.cleaned_up)

    async def test_direct_trade_does_not_manufacture_provider_success_statuses(
        self,
    ) -> None:
        streamer = _FakeMassiveStreamer(
            [[_live_record(trade_id="without-status")]]
        )
        observed_statuses: list[str] = []

        artifact = await capture_massive_live(
            "QQQ",
            1,
            streamer=streamer,
            status_callback=observed_statuses.append,
        )

        self.assertEqual(observed_statuses, [])
        self.assertEqual(
            artifact["events"][0]["provider_record"]["i"],
            "without-status",
        )
        self.assertTrue(streamer.cleaned_up)

    async def test_duplicate_observed_statuses_are_reported_once(self) -> None:
        connected = {
            "ev": "status",
            "status": "connected",
            "message": "Connected Successfully",
        }
        streamer = _FakeMassiveStreamer(
            [[connected], [connected, _live_record()]]
        )
        observed_statuses: list[str] = []

        await capture_massive_live(
            "QQQ",
            1,
            streamer=streamer,
            status_callback=observed_statuses.append,
        )

        self.assertEqual(observed_statuses, ["Connected."])

    async def test_subscription_success_requires_exact_positive_status_evidence(
        self,
    ) -> None:
        streamer = _FakeMassiveStreamer(
            [
                [
                    {
                        "ev": "status",
                        "status": "success",
                        "message": "unsubscribed to: T.QQQ",
                    },
                    {
                        "ev": "status",
                        "status": "success",
                        "message": "subscribed to: T.QQQX",
                    },
                    _live_record(trade_id="after-nonmatching-statuses"),
                ]
            ]
        )
        observed_statuses: list[str] = []

        artifact = await capture_massive_live(
            "QQQ",
            1,
            streamer=streamer,
            status_callback=observed_statuses.append,
        )

        self.assertEqual(observed_statuses, [])
        self.assertEqual(
            artifact["events"][0]["provider_record"]["i"],
            "after-nonmatching-statuses",
        )

    async def test_authentication_failure_is_canonical_redacted_and_unpromoted(
        self,
    ) -> None:
        secret = "fake-api-key-that-must-not-appear"
        streamer = _FakeMassiveStreamer(
            [
                [
                    {
                        "ev": "status",
                        "status": "auth_failed",
                        "message": f"authentication failed for {secret}",
                    }
                ]
            ]
        )
        output = StringIO()

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            with self.assertRaisesRegex(
                SeamProbeError,
                "Massive authentication or authorization failed",
            ) as raised:
                await run_capture_command(
                    "QQQ",
                    1,
                    artifact_path,
                    streamer=streamer,
                    output_stream=output,
                )
            self.assertFalse(artifact_path.exists())

        self.assertNotIn(secret, str(raised.exception))
        self.assertNotIn(secret, output.getvalue())
        self.assertTrue(streamer.cleaned_up)

    async def test_subscription_failure_is_canonical_and_unpromoted(self) -> None:
        streamer = _FakeMassiveStreamer(
            [
                [
                    {
                        "ev": "status",
                        "status": "subscription_failed",
                        "message": "failed to subscribe to: T.QQQ",
                    }
                ]
            ]
        )

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            with self.assertRaisesRegex(
                SeamProbeError,
                "Massive subscription failed for T.QQQ",
            ):
                await run_capture_command(
                    "QQQ",
                    1,
                    artifact_path,
                    streamer=streamer,
                    output_stream=StringIO(),
                )
            self.assertFalse(artifact_path.exists())

        self.assertTrue(streamer.cleaned_up)

    async def test_progress_is_single_line_bounded_and_fifo_neutral(self) -> None:
        target = 500
        records = [
            _live_record(trade_id=f"trade-{index:03d}", sequence=index)
            for index in range(target)
        ]
        expected = deepcopy(records)
        streamer = _FakeMassiveStreamer([records])
        output = StringIO()

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            artifact = await run_capture_command(
                "QQQ",
                target,
                artifact_path,
                streamer=streamer,
                output_stream=output,
            )

        rendered = output.getvalue()
        progress_updates = rendered.count("\rCaptured ")
        self.assertLessEqual(progress_updates, MAX_CAPTURE_PROGRESS_UPDATES + 1)
        self.assertIn("\rCaptured 0 trades...", rendered)
        self.assertIn("\rCaptured 500 trades.\n", rendered)
        prior_message = "Captured 475 trades..."
        self.assertIn(
            "\r" + " " * len(prior_message) + "\rCaptured 500 trades.\n",
            rendered,
        )
        self.assertNotIn("\nCaptured 1 trades", rendered)
        self.assertEqual(
            [
                event["provider_record"]
                for event in artifact["events"]
            ],
            expected,
        )
        self.assertEqual(
            [event["capture_index"] for event in artifact["events"]],
            list(range(target)),
        )

    async def test_idle_timeout_before_any_provider_activity_is_distinct(self) -> None:
        timer = _ControlledIdleTimer()
        streamer = _HangingMassiveStreamer([])

        timeout = await self._run_until_idle_timeout(
            streamer,
            timer,
            timer_call_number=1,
            target=1,
        )

        self.assertEqual(
            str(timeout),
            "Timed out waiting for Massive WebSocket activity.",
        )
        self.assertEqual(timeout.captured_count, 0)
        self.assertFalse(timeout.provider_activity_observed)

    async def test_idle_timeout_after_status_activity_without_trade_is_distinct(
        self,
    ) -> None:
        timer = _ControlledIdleTimer()
        streamer = _HangingMassiveStreamer(
            [[{"ev": "status", "status": "connected"}]]
        )

        timeout = await self._run_until_idle_timeout(
            streamer,
            timer,
            timer_call_number=2,
            target=1,
        )

        self.assertEqual(
            str(timeout),
            "Provider active, but no QQQ trade arrived before the idle timeout.",
        )
        self.assertEqual(timeout.captured_count, 0)
        self.assertTrue(timeout.provider_activity_observed)

    async def test_idle_timeout_after_partial_capture_reports_count_and_no_artifact(
        self,
    ) -> None:
        timer = _ControlledIdleTimer()
        streamer = _HangingMassiveStreamer(
            [[_live_record(trade_id="partial")]]
        )

        timeout = await self._run_until_idle_timeout(
            streamer,
            timer,
            timer_call_number=2,
            target=2,
        )

        self.assertEqual(
            str(timeout),
            "Capture stalled after 1 trades; no provider activity arrived "
            "before the idle timeout.",
        )
        self.assertEqual(timeout.captured_count, 1)
        self.assertTrue(timeout.provider_activity_observed)

    async def test_early_stream_termination_cleans_up_and_writes_no_artifact(
        self,
    ) -> None:
        streamer = _FakeMassiveStreamer(
            [[_live_record(trade_id="only-partial")]]
        )

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            with self.assertRaisesRegex(
                SeamProbeError,
                "ended after 1 of 2 requested trades",
            ):
                await run_capture_command(
                    "QQQ",
                    2,
                    artifact_path,
                    streamer=streamer,
                    output_stream=StringIO(),
                )
            self.assertFalse(artifact_path.exists())

        self.assertTrue(streamer.cleaned_up)

    async def test_cancellation_cleans_up_without_promoting_partial_evidence(
        self,
    ) -> None:
        timer = _ControlledIdleTimer()
        partial_count = 237
        streamer = _HangingMassiveStreamer(
            [
                [
                    _live_record(
                        trade_id=f"partial-before-cancel-{index}",
                        sequence=index,
                    )
                    for index in range(partial_count)
                ]
            ]
        )
        output = StringIO()
        console = CaptureConsole(output, 500)

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            capture_task = asyncio.create_task(
                run_capture_command(
                    "QQQ",
                    500,
                    artifact_path,
                    streamer=streamer,
                    console=console,
                    idle_timer_factory=timer,
                )
            )
            await timer.wait_for_call(2)
            capture_task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(capture_task, timeout=2.0)
            self.assertFalse(artifact_path.exists())

        await asyncio.sleep(0)
        self.assertEqual(console.captured_count, partial_count)
        self.assertIn("\rCaptured 225 trades...", output.getvalue())
        self.assertNotIn("\rCaptured 237 trades", output.getvalue())
        self.assertTrue(streamer.cleaned_up)
        self.assertTrue(timer.all_started_timers_finished)
        self._assert_no_live_owned_tasks(timer)

    async def test_existing_output_preflight_does_not_start_stream(self) -> None:
        streamer = _FakeMassiveStreamer([[_live_record()]])

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            artifact_path.write_text("existing evidence", encoding="utf-8")
            with self.assertRaisesRegex(SeamProbeError, "refusing to overwrite"):
                await run_capture_command(
                    "QQQ",
                    1,
                    artifact_path,
                    streamer=streamer,
                    output_stream=StringIO(),
                )
            self.assertEqual(
                artifact_path.read_text(encoding="utf-8"),
                "existing evidence",
            )

        self.assertEqual(streamer.commands, [])
        self.assertFalse(streamer.cleaned_up)

    async def test_startup_feed_redacts_credentials_and_url_parameters(self) -> None:
        secret = "must-not-be-rendered"
        streamer = _FakeMassiveStreamer([[_live_record()]])
        streamer.websocket_url = (
            f"wss://operator:{secret}@delayed.massive.com/stocks"
            f"?apiKey={secret}#private"
        )
        output = StringIO()

        with tempfile.TemporaryDirectory() as temporary_directory:
            await run_capture_command(
                "QQQ",
                1,
                Path(temporary_directory) / "capture.json",
                streamer=streamer,
                output_stream=output,
            )

        rendered = output.getvalue()
        self.assertIn("Feed: wss://delayed.massive.com/stocks\n", rendered)
        self.assertNotIn(secret, rendered)
        self.assertNotIn("operator", rendered)
        self.assertNotIn("apiKey", rendered)

    def test_parser_exposes_conservative_configurable_idle_timeout(self) -> None:
        parser = build_parser()
        default_args = parser.parse_args(
            ["capture", "--output", "capture.json"]
        )
        custom_args = parser.parse_args(
            [
                "capture",
                "--output",
                "capture.json",
                "--idle-timeout-seconds",
                "7.5",
            ]
        )

        self.assertEqual(
            default_args.idle_timeout_seconds,
            DEFAULT_CAPTURE_IDLE_TIMEOUT_SECONDS,
        )
        self.assertEqual(DEFAULT_CAPTURE_IDLE_TIMEOUT_SECONDS, 120.0)
        self.assertEqual(custom_args.idle_timeout_seconds, 7.5)

    async def _run_until_idle_timeout(
        self,
        streamer: "_HangingMassiveStreamer",
        timer: "_ControlledIdleTimer",
        *,
        timer_call_number: int,
        target: int,
    ) -> CaptureIdleTimeout:
        baseline_tasks = set(asyncio.all_tasks())
        output = StringIO()
        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            capture_task = asyncio.create_task(
                run_capture_command(
                    "QQQ",
                    target,
                    artifact_path,
                    streamer=streamer,
                    output_stream=output,
                    idle_timer_factory=timer,
                )
            )
            timer_index = await timer.wait_for_call(timer_call_number)
            timer.fire(timer_index)
            with self.assertRaises(CaptureIdleTimeout) as raised:
                await asyncio.wait_for(capture_task, timeout=2.0)
            self.assertFalse(artifact_path.exists())

        await asyncio.sleep(0)
        self.assertTrue(streamer.cleaned_up)
        self.assertTrue(timer.all_started_timers_finished)
        leaked = [
            task
            for task in asyncio.all_tasks()
            if task not in baseline_tasks and not task.done()
        ]
        self.assertEqual(leaked, [])
        return raised.exception

    def _assert_no_live_owned_tasks(self, timer: "_ControlledIdleTimer") -> None:
        leaked = [
            task
            for task in asyncio.all_tasks()
            if task in timer.owner_tasks and not task.done()
        ]
        self.assertEqual(leaked, [])


class M1BCaptureCliTests(unittest.TestCase):
    def test_main_reports_all_three_idle_states_without_promoting_artifact(
        self,
    ) -> None:
        cases = (
            (
                "no-activity",
                _HangingMassiveStreamer([]),
                1,
                1,
                "Timed out waiting for Massive WebSocket activity.",
                0,
            ),
            (
                "status-only",
                _HangingMassiveStreamer(
                    [[{"ev": "status", "status": "connected"}]]
                ),
                1,
                2,
                "Provider active, but no QQQ trade arrived before the idle timeout.",
                0,
            ),
            (
                "partial",
                _HangingMassiveStreamer(
                    [[_live_record(trade_id="cli-partial")]]
                ),
                2,
                2,
                "Capture stalled after 1 trades; no provider activity arrived "
                "before the idle timeout.",
                1,
            ),
        )

        for (
            case_name,
            streamer,
            target,
            timer_call,
            expected_error,
            expected_count,
        ) in cases:
            with self.subTest(case=case_name):
                stdout = StringIO()
                stderr = StringIO()
                timer = _NthCallIdleTimer(timer_call)
                with tempfile.TemporaryDirectory() as temporary_directory:
                    artifact_path = Path(temporary_directory) / "capture.json"
                    with redirect_stdout(stdout), redirect_stderr(stderr):
                        exit_code = main(
                            [
                                "capture",
                                "--symbol",
                                "QQQ",
                                "--event-count",
                                str(target),
                                "--idle-timeout-seconds",
                                "3",
                                "--output",
                                str(artifact_path),
                            ],
                            capture_streamer=streamer,
                            idle_timer_factory=timer,
                            runtime_environment_loader=lambda: None,
                        )
                    self.assertFalse(artifact_path.exists())

                self.assertEqual(exit_code, 1)
                self.assertIn("M1B Massive seam capture\n", stdout.getvalue())
                self.assertIn("\rCaptured 0 trades...", stdout.getvalue())
                self.assertIn(
                    "M1B diagnostic error: " + expected_error,
                    stderr.getvalue(),
                )
                self.assertIn(
                    f"Captured {expected_count} trades.",
                    stderr.getvalue(),
                )
                self.assertIn(
                    "No completed capture artifact was written.",
                    stderr.getvalue(),
                )
                self.assertNotIn("Traceback", stdout.getvalue())
                self.assertNotIn("Traceback", stderr.getvalue())
                self.assertTrue(streamer.cleaned_up)
                self.assertTrue(timer.all_started_timers_finished)

    def test_main_auth_failure_redacts_secret_and_writes_no_artifact(self) -> None:
        secret = "cli-secret-must-never-appear"
        streamer = _FakeMassiveStreamer(
            [
                [
                    {
                        "ev": "status",
                        "status": "auth_failed",
                        "message": f"authentication failed for {secret}",
                    }
                ]
            ]
        )
        streamer.websocket_url = (
            f"wss://operator:{secret}@delayed.massive.com/stocks"
            f"?apiKey={secret}"
        )
        stdout = StringIO()
        stderr = StringIO()

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            with patch.dict(os.environ, {"POLYGON_API_KEY": secret}):
                with redirect_stdout(stdout), redirect_stderr(stderr):
                    exit_code = main(
                        [
                            "capture",
                            "--output",
                            str(artifact_path),
                        ],
                        capture_streamer=streamer,
                        runtime_environment_loader=lambda: None,
                    )
            self.assertFalse(artifact_path.exists())

        combined = stdout.getvalue() + stderr.getvalue()
        self.assertEqual(exit_code, 1)
        self.assertNotIn(secret, combined)
        self.assertNotIn("operator", combined)
        self.assertIn(
            "M1B diagnostic error: Massive authentication or authorization failed.",
            stderr.getvalue(),
        )
        self.assertNotIn("Traceback", combined)
        self.assertTrue(streamer.cleaned_up)

    def test_main_invalid_websocket_uri_is_concise_redacted_and_unpromoted(
        self,
    ) -> None:
        secret = "invalid-uri-secret-must-never-appear"
        streamer = _InvalidURIMassiveStreamer(secret)
        stdout = StringIO()
        stderr = StringIO()

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            with patch.dict(os.environ, {"POLYGON_API_KEY": secret}):
                with redirect_stdout(stdout), redirect_stderr(stderr):
                    exit_code = main(
                        [
                            "capture",
                            "--output",
                            str(artifact_path),
                        ],
                        capture_streamer=streamer,
                        runtime_environment_loader=lambda: None,
                    )
            self.assertFalse(artifact_path.exists())

        combined = stdout.getvalue() + stderr.getvalue()
        self.assertEqual(exit_code, 1)
        self.assertIn("M1B diagnostic error:", stderr.getvalue())
        self.assertIn("<redacted>", stderr.getvalue())
        self.assertIn(
            "No completed capture artifact was written.",
            stderr.getvalue(),
        )
        self.assertNotIn(secret, combined)
        self.assertNotIn("Traceback", combined)
        self.assertTrue(streamer.cleaned_up)
        self.assertEqual(streamer.commands[-1], "disconnect")

    def test_main_capture_keyboard_interrupt_reports_exact_partial_count(self) -> None:
        partial_count = 237
        streamer = _InterruptingMassiveStreamer(
            [
                [
                    _live_record(
                        trade_id=f"interrupt-{index}",
                        sequence=index,
                    )
                    for index in range(partial_count)
                ]
            ]
        )
        stdout = StringIO()
        stderr = StringIO()

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            with redirect_stdout(stdout), redirect_stderr(stderr):
                exit_code = main(
                    [
                        "capture",
                        "--symbol",
                        "QQQ",
                        "--event-count",
                        "500",
                        "--output",
                        str(artifact_path),
                    ],
                    capture_streamer=streamer,
                    runtime_environment_loader=lambda: None,
                )
            self.assertFalse(artifact_path.exists())

        self.assertEqual(exit_code, 130)
        self.assertIn("M1B capture interrupted by user.", stderr.getvalue())
        self.assertIn("Captured 237 trades.", stderr.getvalue())
        self.assertIn(
            "No completed capture artifact was written.",
            stderr.getvalue(),
        )
        self.assertNotIn("Traceback", stdout.getvalue() + stderr.getvalue())
        self.assertTrue(streamer.cleaned_up)

    def test_main_compare_keyboard_interrupt_is_clean(self) -> None:
        stdout = StringIO()
        stderr = StringIO()

        async def unused_history_fetcher(*args: Any, **kwargs: Any) -> Any:
            del args, kwargs
            return None

        def interrupt_runner(awaitable: Any) -> Any:
            awaitable.close()
            raise KeyboardInterrupt

        with tempfile.TemporaryDirectory() as temporary_directory:
            capture_path = Path(temporary_directory) / "capture.json"
            report_path = Path(temporary_directory) / "report.json"
            write_capture_artifact(
                capture_path,
                _capture([_live_record()]),
            )
            with redirect_stdout(stdout), redirect_stderr(stderr):
                exit_code = main(
                    [
                        "compare",
                        str(capture_path),
                        "--output",
                        str(report_path),
                    ],
                    runtime_environment_loader=lambda: None,
                    history_window_fetcher=unused_history_fetcher,
                    async_runner=interrupt_runner,
                )
            self.assertFalse(report_path.exists())

        self.assertEqual(exit_code, 130)
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn("M1B compare interrupted by user.", stderr.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())

    def test_interrupted_writer_removes_the_path_created_by_that_write(self) -> None:
        artifact = _capture([_live_record()])
        real_path_open = Path.open

        def interrupted_open(path: Path, *args: Any, **kwargs: Any) -> Any:
            real_handle = real_path_open(path, *args, **kwargs)
            return _InterruptingWriteContext(real_handle)

        with tempfile.TemporaryDirectory() as temporary_directory:
            artifact_path = Path(temporary_directory) / "capture.json"
            with patch.object(Path, "open", new=interrupted_open):
                with self.assertRaises(KeyboardInterrupt):
                    write_capture_artifact(artifact_path, artifact)
            self.assertFalse(artifact_path.exists())


class M1BProductionBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_diagnostic_does_not_change_current_warm_boot_contract(
        self,
    ) -> None:
        """Production still sorts by compatibility t and filters by t only."""

        historical_ticks = [
            _compatibility_tick(timestamp_ms=100, trade_id="same-ms-first", sequence=30),
            _compatibility_tick(timestamp_ms=100, trade_id="same-ms-second", sequence=10),
            _compatibility_tick(timestamp_ms=99, trade_id="earlier", sequence=20),
        ]
        historical_client = _FixedHistoricalClient(historical_ticks)
        pipeline_factory = _RecordingPipelineFactory(ready_after_ticks=3)
        live_queue = TickDeque(maxsize=4)
        await live_queue.append_many(
            [
                _compatibility_tick(
                    timestamp_ms=100,
                    trade_id="not-a-historical-id",
                    sequence=999,
                    source="live",
                ),
                _compatibility_tick(
                    timestamp_ms=101,
                    trade_id="future",
                    sequence=1,
                    source="live",
                ),
            ]
        )

        result = await warm_boot_pipeline(
            historical_client=historical_client,
            symbol="QQQ",
            live_tick_queue=live_queue,
            end_timestamp_ms=100,
            fetch_increment=3,
            pipeline_factory=pipeline_factory,
        )
        live_queue.close()
        retained_live_ticks = await live_queue.pop_batch(max_items=4)

        # Compatibility t alone determines chronology. The equal-t records
        # retain provider-return order even though their sequences decrease.
        self.assertEqual(
            [
                tick[PROVIDER_EVIDENCE_KEY]["record"]["id"]
                for tick in result.pipeline.ticks
            ],
            ["earlier", "same-ms-first", "same-ms-second"],
        )
        # The queued t=100 record is discarded despite a nonmatching identity;
        # only the t=101 record survives the timestamp watermark.
        self.assertEqual(result.discarded_live_overlap_count, 1)
        self.assertEqual(
            [tick[PROVIDER_EVIDENCE_KEY]["record"]["i"] for tick in retained_live_ticks],
            ["future"],
        )


def _capture(records: list[dict[str, Any]]) -> dict[str, Any]:
    return make_capture_artifact(
        "QQQ",
        records,
        capture_started_at=CAPTURE_STARTED_AT,
        capture_ended_at=CAPTURE_ENDED_AT,
    )


def _compare(
    live_records: list[dict[str, Any]],
    historical_records: list[dict[str, Any]],
) -> dict[str, Any]:
    report = compare_capture(_capture(live_records), historical_records)
    if report["status"] != PARITY_ANALYSIS_COMPLETE:
        raise AssertionError(f"fixture did not produce overlap: {report}")
    return report


def _live_record(
    *,
    trade_id: str = "trade-1",
    exchange: Any = 4,
    trf_id: Any = None,
    price: Any = 500.25,
    size: Any = 10,
    sip_ms: Any = SIP_MS,
    sequence: Any = 100,
    conditions: Any = None,
    include_sequence: bool = True,
    include_conditions: bool = True,
    include_optional_metadata: bool = True,
) -> dict[str, Any]:
    record: dict[str, Any] = {
        "ev": "T",
        "sym": "QQQ",
        "x": exchange,
        "i": trade_id,
        "p": price,
        "s": size,
        "t": sip_ms,
        "unknown_provider_field": {"nested": ["kept"]},
    }
    if include_sequence:
        record["q"] = sequence
    if include_conditions:
        record["c"] = [12, 37] if conditions is None else conditions
    if include_optional_metadata:
        record.update(
            {
                "ds": "10.0000",
                "z": 3,
                "pt": SIP_MS - 1,
                "trft": SIP_MS - 2,
            }
        )
    if trf_id is not None:
        record["trfi"] = trf_id
    return record


def _historical_record(
    *,
    trade_id: str = "trade-1",
    exchange: Any = 4,
    trf_id: Any = None,
    price: Any = 500.25,
    size: Any = 10,
    sip_ns: Any = SIP_MS * 1_000_000 + 101,
    sequence: Any = 100,
    conditions: Any = None,
    include_sequence: bool = True,
    include_conditions: bool = True,
    include_optional_metadata: bool = True,
    correction: Any = None,
) -> dict[str, Any]:
    record: dict[str, Any] = {
        "exchange": exchange,
        "id": trade_id,
        "price": price,
        "size": size,
        "sip_timestamp": sip_ns,
        "unknown_historical_field": {"kept": True},
    }
    if include_sequence:
        record["sequence_number"] = sequence
    if include_conditions:
        record["conditions"] = [12, 37] if conditions is None else conditions
    if include_optional_metadata:
        record.update(
            {
                "decimal_size": "10.0000",
                "tape": 3,
                "participant_timestamp": (SIP_MS - 1) * 1_000_000,
                "trf_timestamp": (SIP_MS - 2) * 1_000_000,
            }
        )
    if trf_id is not None:
        record["trf_id"] = trf_id
    if correction is not None:
        record["correction"] = correction
    return record


def _compatibility_tick(
    *,
    timestamp_ms: int,
    trade_id: str,
    sequence: int,
    source: str = "historical",
) -> dict[str, Any]:
    id_key = "id" if source == "historical" else "i"
    sequence_key = "sequence_number" if source == "historical" else "q"
    return {
        "p": 500.0,
        "s": 1,
        "t": timestamp_ms,
        PROVIDER_EVIDENCE_KEY: {
            "provider": "massive_polygon",
            "source": source,
            "record": {
                id_key: trade_id,
                sequence_key: sequence,
            },
        },
    }


class _FakeMassiveStreamer(BaseTradeStreamer):
    def __init__(self, payloads: list[Any]) -> None:
        super().__init__(symbol="QQQ")
        self._payloads = deepcopy(payloads)
        self.commands: list[str] = []
        self.cleaned_up = False

    async def connect(self) -> None:
        self.commands.append("connect")

    async def authenticate(self) -> None:
        self.commands.append("authenticate")

    async def subscribe(self, symbol: str) -> None:
        self.commands.append(f"subscribe:{symbol}")

    async def disconnect(self) -> None:
        self.commands.append("disconnect")
        self.cleaned_up = True

    async def raw_messages(self) -> AsyncIterator[Any]:
        for payload in self._payloads:
            yield deepcopy(payload)

    async def stream_raw_payloads(self) -> AsyncIterator[Any]:
        await self.connect()
        try:
            await self.authenticate()
            await self.subscribe(self.symbol)
            async for payload in self.raw_messages():
                yield payload
        finally:
            await self.disconnect()

    def extract_trade_ticks(self, raw_message: Any) -> list[dict[str, Any]]:
        return extract_polygon_trade_ticks(raw_message)


class _HangingMassiveStreamer(_FakeMassiveStreamer):
    """Yield a finite script, then remain idle until cancellation."""

    async def raw_messages(self) -> AsyncIterator[Any]:
        for payload in self._payloads:
            yield deepcopy(payload)
        await asyncio.Future()


class _InterruptingMassiveStreamer(_FakeMassiveStreamer):
    """Raise the same BaseException delivered by an operator Ctrl+C."""

    async def raw_messages(self) -> AsyncIterator[Any]:
        for payload in self._payloads:
            yield deepcopy(payload)
        raise KeyboardInterrupt


class _InvalidURIMassiveStreamer(_FakeMassiveStreamer):
    """Raise the installed WebSocket configuration exception without I/O."""

    def __init__(self, secret: str) -> None:
        super().__init__([])
        self._secret = secret

    async def raw_messages(self) -> AsyncIterator[Any]:
        raise InvalidURI(
            f"wss://delayed.massive.com/stocks?apiKey={self._secret}",
            f"invalid test credential {self._secret}",
        )
        yield  # pragma: no cover - preserves the async-generator contract.


class _ControlledIdleTimer:
    """Let a test trigger a specific watchdog timer without wall-clock sleeps."""

    def __init__(self) -> None:
        self._events: list[asyncio.Event] = []
        self._started: asyncio.Queue[int] = asyncio.Queue()
        self._finished: set[int] = set()
        self.owner_tasks: set[asyncio.Task[Any]] = set()
        self.requested_seconds: list[float] = []

    def __call__(self, seconds: float) -> Any:
        timer_index = len(self._events)
        timer_event = asyncio.Event()
        self._events.append(timer_event)
        self.requested_seconds.append(seconds)

        async def wait_for_release() -> None:
            current_task = asyncio.current_task()
            if current_task is not None:
                self.owner_tasks.add(current_task)
            self._started.put_nowait(timer_index)
            try:
                await timer_event.wait()
            finally:
                self._finished.add(timer_index)

        return wait_for_release()

    async def wait_for_call(self, call_number: int) -> int:
        observed_index = -1
        while observed_index + 1 < call_number:
            observed_index = await asyncio.wait_for(
                self._started.get(),
                timeout=2.0,
            )
        return observed_index

    def fire(self, timer_index: int) -> None:
        self._events[timer_index].set()

    @property
    def all_started_timers_finished(self) -> bool:
        return set(range(len(self._events))).issubset(self._finished)


class _NthCallIdleTimer:
    """Complete exactly one selected watchdog call without using a clock."""

    def __init__(self, completing_call: int) -> None:
        self._completing_call = completing_call
        self._call_count = 0
        self._finished: set[int] = set()

    def __call__(self, seconds: float) -> Any:
        del seconds
        self._call_count += 1
        call_number = self._call_count

        async def wait_or_complete() -> None:
            try:
                if call_number == self._completing_call:
                    return
                await asyncio.Future()
            finally:
                self._finished.add(call_number)

        return wait_or_complete()

    @property
    def all_started_timers_finished(self) -> bool:
        return set(range(1, self._call_count + 1)).issubset(self._finished)


class _InterruptingWriteContext:
    """Write a prefix, then model Ctrl+C inside the filesystem write."""

    def __init__(self, handle: Any) -> None:
        self._handle = handle

    def __enter__(self) -> "_InterruptingWriteContext":
        self._handle.__enter__()
        return self

    def __exit__(self, *args: Any) -> Any:
        return self._handle.__exit__(*args)

    def write(self, value: str) -> int:
        prefix = value[: max(1, len(value) // 2)]
        self._handle.write(prefix)
        self._handle.flush()
        raise KeyboardInterrupt


class _ProbeResponse:
    def __init__(self, status: int, payload: Mapping[str, Any]) -> None:
        self.status = status
        self._payload = deepcopy(dict(payload))

    async def __aenter__(self) -> "_ProbeResponse":
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None

    async def json(self, content_type: Any = None) -> Mapping[str, Any]:
        del content_type
        return deepcopy(self._payload)

    async def text(self) -> str:
        return "offline response"


class _ProbeSession:
    def __init__(
        self,
        pages: Mapping[Any, _ProbeResponse],
        requests: list[dict[str, Any]],
    ) -> None:
        self._pages = pages
        self._requests = requests

    async def __aenter__(self) -> "_ProbeSession":
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None

    def get(self, url: str, params: Mapping[str, Any]) -> _ProbeResponse:
        copied_params = deepcopy(dict(params))
        self._requests.append({"url": url, "params": copied_params})
        cursor = copied_params.get("cursor")
        return self._pages[cursor]


class _ProbeSessionFactory:
    def __init__(self, pages: Mapping[Any, _ProbeResponse]) -> None:
        self._pages = pages
        self.requests: list[dict[str, Any]] = []

    def __call__(self) -> _ProbeSession:
        return _ProbeSession(self._pages, self.requests)


class _FixedHistoricalClient(HistoricalDataClient):
    def __init__(self, ticks: list[dict[str, Any]]) -> None:
        self._ticks = deepcopy(ticks)

    async def fetch_historical_ticks(
        self,
        symbol: str,
        target_count: int,
        end_timestamp_ms: int,
    ) -> AsyncIterator[Mapping[str, Any]]:
        del symbol, end_timestamp_ms
        for tick in self._ticks[:target_count]:
            yield deepcopy(tick)


class _RecordingPipeline:
    def __init__(self, ready_after_ticks: int) -> None:
        self._ready_after_ticks = ready_after_ticks
        self.ticks: list[dict[str, Any]] = []

    @property
    def is_ready(self) -> bool:
        return len(self.ticks) >= self._ready_after_ticks

    async def process_tick(self, tick: dict[str, Any]) -> None:
        self.ticks.append(deepcopy(tick))


class _RecordingPipelineFactory:
    def __init__(self, ready_after_ticks: int) -> None:
        self._ready_after_ticks = ready_after_ticks

    def __call__(self) -> _RecordingPipeline:
        return _RecordingPipeline(self._ready_after_ticks)


if __name__ == "__main__":
    unittest.main()
