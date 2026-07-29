from __future__ import annotations

import asyncio
from contextlib import redirect_stdout
import io
import math
import os
from pathlib import Path
import sys
import threading
from typing import Any, AsyncIterator, Mapping
import unittest
from unittest.mock import AsyncMock, patch

import pandas as pd


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_stream import HistoricalDataClient, TickDeque  # noqa: E402
from core_shared.database_adapter import (  # noqa: E402
    AlphaManifestRepository,
    SQLiteManifestAdapter,
)
from core_shared.pipeline_factory import (  # noqa: E402
    EvaluationHeartbeat,
    InformationPipeline,
    warm_boot_pipeline,
)
from engine_research.matrix_builder import MatrixBuilder  # noqa: E402
from tools import harness  # noqa: E402


class HarnessTests(unittest.IsolatedAsyncioTestCase):
    async def test_warm_boot_filters_overlap_and_preserves_future_ticks(
        self,
    ) -> None:
        historical_client = _CumulativeHistoricalClient(
            [_tick(timestamp) for timestamp in range(99, 105)]
        )
        pipeline_factory = _RecordingPipelineFactory(ready_after_ticks=3)
        live_queue = TickDeque()
        live_queue.append_many(
            [_tick(timestamp) for timestamp in (103, 104, 105, 106)]
        )

        result = await warm_boot_pipeline(
            historical_client=historical_client,
            symbol="TEST",
            live_tick_queue=live_queue,
            end_timestamp_ms=104,
            fetch_increment=2,
            pipeline_factory=pipeline_factory,
        )

        live_queue.close()
        retained_live_ticks = await live_queue.pop_batch(max_items=10)

        self.assertEqual(historical_client.requested_counts, [2, 4])
        self.assertEqual(
            [tick["t"] for tick in result.pipeline.tick_processor.ticks],
            [101, 102, 103, 104],
        )
        self.assertEqual(result.final_historical_timestamp_ms, 104)
        self.assertEqual(result.discarded_live_overlap_count, 2)
        self.assertEqual(live_queue.stats.overlap_ticks_discarded, 2)
        self.assertEqual(
            [tick["t"] for tick in retained_live_ticks],
            [105, 106],
        )

    async def test_warm_boot_expands_until_processor_reports_ready(
        self,
    ) -> None:
        historical_client = _CumulativeHistoricalClient(
            [_tick(timestamp) for timestamp in range(1, 11)]
        )
        pipeline_factory = _RecordingPipelineFactory(ready_after_ticks=5)

        result = await warm_boot_pipeline(
            historical_client=historical_client,
            symbol="TEST",
            live_tick_queue=TickDeque(),
            end_timestamp_ms=10,
            fetch_increment=2,
            pipeline_factory=pipeline_factory,
        )

        self.assertEqual(historical_client.requested_counts, [2, 4, 6])
        self.assertEqual(
            [len(processor.ticks) for processor in pipeline_factory.processors],
            [2, 4, 6],
        )
        self.assertTrue(result.pipeline.is_ready)
        self.assertEqual(result.historical_tick_count, 6)

    def test_parser_defaults_fuzz_off_and_accepts_flag(self) -> None:
        default_args = harness.build_parser().parse_args([])
        fuzz_args = harness.build_parser().parse_args(
            ["--mode", "simulate", "--fuzz"]
        )
        stress_args = harness.build_parser().parse_args(
            ["--mode", "stress_test", "--fuzz"]
        )
        stall_args = harness.build_parser().parse_args(
            ["--mode", "simulate", "--simulate-stall"]
        )
        database_args = harness.build_parser().parse_args(
            ["--db-path", "research-alpha.db"]
        )

        self.assertFalse(default_args.fuzz)
        self.assertFalse(default_args.simulate_stall)
        self.assertEqual(default_args.db_path, harness.DEFAULT_DB_PATH)
        self.assertEqual(default_args.db_path, "data/live_alpha.db")
        self.assertTrue(fuzz_args.fuzz)
        self.assertEqual(stress_args.mode, "stress_test")
        self.assertTrue(stress_args.fuzz)
        self.assertTrue(stall_args.simulate_stall)
        self.assertEqual(database_args.db_path, "research-alpha.db")
        self.assertEqual(
            harness.telemetry_log_path_for_mode("simulate"),
            "data/sim_telemetry.log",
        )
        self.assertEqual(
            harness.telemetry_log_path_for_mode("stress_test"),
            "data/sim_telemetry.log",
        )
        self.assertEqual(
            harness.telemetry_log_path_for_mode("clean"),
            "data/telemetry.log",
        )
        self.assertEqual(
            harness.telemetry_log_path_for_mode("raw"),
            "data/telemetry.log",
        )

    def test_independent_mutations_can_poison_the_same_tick(self) -> None:
        tick = {"p": 100.0, "s": 25, "t": 1_000_000}

        with patch.object(
            harness.random,
            "random",
            side_effect=(0.01, 0.75, 0.01, 0.75, 0.01),
        ), patch.object(
            harness.random,
            "uniform",
            return_value=0.50,
        ), patch.object(
            harness.random,
            "randint",
            side_effect=(17, 30),
        ):
            mutated = harness._apply_fuzz_mutations(tick)

        self.assertEqual(tick, {"p": 100.0, "s": 25, "t": 1_000_000})
        self.assertEqual(mutated["p"], 50.0)
        self.assertEqual(mutated["s"], -17)
        self.assertEqual(mutated["t"], 970_000)

    async def test_synthetic_generator_can_emit_nan_price_corruption(self) -> None:
        stop_event = asyncio.Event()
        generator = harness._synthetic_tick_generator(stop_event, fuzz=True)

        with patch.object(
            harness.random,
            "random",
            side_effect=(0.01, 0.01, 0.99, 0.99),
        ):
            tick = await generator.__anext__()
        await generator.aclose()

        self.assertTrue(math.isnan(tick["p"]))
        self.assertGreater(tick["s"], 0)
        self.assertGreater(tick["t"], 0)

    async def test_async_main_routes_fuzz_flag_to_simulator(self) -> None:
        with patch.object(
            harness,
            "load_project_env",
            return_value=None,
        ), patch.object(
            harness,
            "_apply_cli_environment",
        ), patch.object(
            harness,
            "run_simulate_mode",
            new_callable=AsyncMock,
        ) as simulate_mode:
            await harness.async_main(
                [
                    "--mode",
                    "simulate",
                    "--symbol",
                    "SPY",
                    "--fuzz",
                    "--simulate-stall",
                    "--db-path",
                    ":memory:",
                ]
            )

        simulate_mode.assert_awaited_once()
        call = simulate_mode.await_args
        self.assertEqual(call.args, ("SPY", harness.DEFAULT_PROVIDER))
        self.assertTrue(call.kwargs["fuzz"])
        self.assertTrue(call.kwargs["simulate_stall"])
        self.assertIsInstance(
            call.kwargs["manifest_repository"],
            SQLiteManifestAdapter,
        )
        self.assertEqual(
            call.kwargs["manifest_repository"].db_path,
            ":memory:",
        )

    async def test_stress_mode_processes_mock_ticks_through_pipeline(self) -> None:
        observed = {}

        async def mocked_ticks(
            stop_event: asyncio.Event,
            fuzz: bool = False,
        ):
            observed["stop_event"] = stop_event
            observed["fuzz"] = fuzz
            for index, size in enumerate((10, 11, 12)):
                yield {
                    "p": 100.0 + index,
                    "s": size,
                    "t": 1_000 + index,
                }

        with patch.object(
            harness,
            "_synthetic_tick_generator",
            new=mocked_ticks,
        ):
            await harness.run_stress_test_mode("QQQ", fuzz=True)

        self.assertTrue(observed["fuzz"])
        self.assertTrue(observed["stop_event"].is_set())

    async def test_async_main_routes_fuzz_flag_to_stress_mode(self) -> None:
        with patch.object(
            harness,
            "load_project_env",
            return_value=None,
        ), patch.object(
            harness,
            "_apply_cli_environment",
        ), patch.object(
            harness,
            "run_stress_test_mode",
            new_callable=AsyncMock,
        ) as stress_mode:
            await harness.async_main(
                ["--mode", "stress_test", "--symbol", "SPY", "--fuzz"]
            )

        stress_mode.assert_awaited_once_with("SPY", fuzz=True)

    async def test_display_queue_injects_one_math_stall_after_threshold(self) -> None:
        tick_queue = TickDeque()
        harness._attach_single_tick_append(tick_queue)
        for index in range(4):
            tick_queue.append({"p": 100.0 + index, "s": 10, "t": index})
        tick_queue.close()

        processor = harness._build_information_processor()
        with patch.object(
            harness,
            "SIMULATED_STALL_AFTER_TICKS",
            3,
        ), patch.object(
            harness,
            "SIMULATED_STALL_DURATION_SECONDS",
            0.001,
        ), patch.object(harness.sys.stdout, "write"), patch.object(
            harness.sys.stdout,
            "flush",
        ):
            await harness._display_queue(
                tick_queue=tick_queue,
                source_label="simulate",
                processor=processor,
                simulate_stall=True,
            )

        self.assertEqual(processor.state.bar_id, 4)

    async def test_simulate_mode_stops_and_awaits_watchdog(self) -> None:
        existing_tasks = set(asyncio.all_tasks())
        output = io.StringIO()

        with redirect_stdout(output):
            simulation_task = asyncio.create_task(
                harness.run_simulate_mode(
                    "QQQ",
                    harness.DEFAULT_PROVIDER,
                )
            )
            await asyncio.sleep(0.1)
            simulation_task.cancel()
            outcomes = await asyncio.wait_for(
                asyncio.gather(simulation_task, return_exceptions=True),
                timeout=2.0,
            )

        await asyncio.sleep(0)
        lingering_tasks = [
            task
            for task in asyncio.all_tasks()
            if task not in existing_tasks and not task.done()
        ]

        self.assertIsInstance(outcomes[0], asyncio.CancelledError)
        self.assertIn("Simulation shutdown complete.", output.getvalue())
        self.assertEqual(lingering_tasks, [])

    async def test_evaluation_heartbeat_triggers_at_exact_bar_interval(
        self,
    ) -> None:
        existing_tasks = set(asyncio.all_tasks())
        builder = MatrixBuilder(max_rows=10)
        evaluations: list[tuple[tuple[int, ...], tuple[int, ...]]] = []
        evaluations_lock = threading.Lock()

        async def downstream(bar: dict[str, Any]) -> None:
            await builder.process_packet(_matrix_packet(bar))

        def evaluator(
            bars: list[Mapping[str, object]],
            matrix_rows: list[Mapping[str, object]],
        ) -> pd.DataFrame:
            with evaluations_lock:
                evaluations.append(
                    (
                        tuple(int(bar["bar_id"]) for bar in bars),
                        tuple(int(row["bar_id"]) for row in matrix_rows),
                    )
                )
            return pd.DataFrame()

        heartbeat = EvaluationHeartbeat(
            downstream=downstream,
            matrix_builder=builder,
            evaluator=evaluator,
            interval_bars=2,
        )
        heartbeat.enable()

        try:
            for bar_id in range(5):
                await heartbeat.process_bar(_information_bar(bar_id))
            await asyncio.wait_for(heartbeat.wait_for_idle(), timeout=2.0)

            with evaluations_lock:
                ordered_evaluations = sorted(
                    evaluations,
                    key=lambda item: len(item[0]),
                )
            self.assertEqual(heartbeat.completed_bar_count, 5)
            self.assertEqual(heartbeat.evaluation_count, 2)
            self.assertEqual(
                ordered_evaluations,
                [
                    ((0, 1), (0, 1)),
                    ((0, 1, 2, 3), (0, 1, 2, 3)),
                ],
            )
        finally:
            await asyncio.wait_for(heartbeat.shutdown(), timeout=2.0)

        await asyncio.sleep(0)
        lingering_tasks = [
            task
            for task in asyncio.all_tasks()
            if task not in existing_tasks and not task.done()
        ]
        self.assertEqual(lingering_tasks, [])

    async def test_evaluation_thread_does_not_block_bar_ingestion(self) -> None:
        existing_tasks = set(asyncio.all_tasks())
        builder = MatrixBuilder(max_rows=10)
        processed_bar_ids: list[int] = []
        evaluation_started = threading.Event()
        release_evaluation = threading.Event()
        worker_thread_ids: list[int] = []
        event_loop_thread_id = threading.get_ident()

        async def downstream(bar: dict[str, Any]) -> None:
            await builder.process_packet(_matrix_packet(bar))
            processed_bar_ids.append(int(bar["bar_id"]))

        def evaluator(
            bars: list[Mapping[str, object]],
            matrix_rows: list[Mapping[str, object]],
        ) -> pd.DataFrame:
            del bars, matrix_rows
            worker_thread_ids.append(threading.get_ident())
            evaluation_started.set()
            release_evaluation.wait(timeout=2.0)
            return pd.DataFrame([{"serial_number": "SR_background"}])

        heartbeat = EvaluationHeartbeat(
            downstream=downstream,
            matrix_builder=builder,
            evaluator=evaluator,
            interval_bars=2,
        )
        heartbeat.enable()

        try:
            await heartbeat.process_bar(_information_bar(0))
            await heartbeat.process_bar(_information_bar(1))

            for _ in range(100):
                if evaluation_started.is_set():
                    break
                await asyncio.sleep(0.01)
            self.assertTrue(evaluation_started.is_set())

            await asyncio.wait_for(
                heartbeat.process_bar(_information_bar(2)),
                timeout=0.25,
            )
            self.assertEqual(processed_bar_ids, [0, 1, 2])
            self.assertEqual(heartbeat.completed_bar_count, 3)
        finally:
            release_evaluation.set()
            await asyncio.wait_for(heartbeat.shutdown(), timeout=2.0)

        self.assertTrue(worker_thread_ids)
        self.assertNotEqual(worker_thread_ids[0], event_loop_thread_id)
        self.assertEqual(
            heartbeat.last_manifest["serial_number"].tolist(),
            ["SR_background"],
        )
        await asyncio.sleep(0)
        lingering_tasks = [
            task
            for task in asyncio.all_tasks()
            if task not in existing_tasks and not task.done()
        ]
        self.assertEqual(lingering_tasks, [])

    async def test_heartbeat_persists_manifest_and_stops_database_worker(
        self,
    ) -> None:
        existing_tasks = set(asyncio.all_tasks())
        adapter = SQLiteManifestAdapter(":memory:")
        builder = MatrixBuilder(max_rows=10)

        async def downstream(bar: dict[str, Any]) -> None:
            await builder.process_packet(_matrix_packet(bar))

        def evaluator(
            bars: list[Mapping[str, object]],
            matrix_rows: list[Mapping[str, object]],
        ) -> pd.DataFrame:
            del bars, matrix_rows
            return _surviving_manifest()

        heartbeat = EvaluationHeartbeat(
            downstream=downstream,
            matrix_builder=builder,
            evaluator=evaluator,
            interval_bars=2,
            asset="qqq",
            manifest_repository=adapter,
        )
        persisted_patterns: list[dict] = []

        try:
            heartbeat.enable()
            await heartbeat.process_bar(_information_bar(0))
            await heartbeat.process_bar(_information_bar(1))
            await asyncio.wait_for(heartbeat.shutdown(), timeout=2.0)
            persisted_patterns = adapter.get_active_patterns("QQQ")
        finally:
            await asyncio.wait_for(heartbeat.shutdown(), timeout=2.0)
            adapter.close()

        self.assertEqual(len(persisted_patterns), 1)
        self.assertEqual(
            persisted_patterns[0]["serial_number"],
            "SR_price__delta",
        )
        self.assertEqual(persisted_patterns[0]["asset"], "QQQ")

        await asyncio.sleep(0)
        lingering_tasks = [
            task
            for task in asyncio.all_tasks()
            if task not in existing_tasks and not task.done()
        ]
        self.assertEqual(lingering_tasks, [])

    async def test_database_writer_does_not_block_bar_ingestion(self) -> None:
        existing_tasks = set(asyncio.all_tasks())
        event_loop_thread_id = threading.get_ident()
        repository = _BlockingManifestRepository()
        builder = MatrixBuilder(max_rows=10)

        async def downstream(bar: dict[str, Any]) -> None:
            await builder.process_packet(_matrix_packet(bar))

        def evaluator(
            bars: list[Mapping[str, object]],
            matrix_rows: list[Mapping[str, object]],
        ) -> pd.DataFrame:
            del bars, matrix_rows
            return _surviving_manifest()

        heartbeat = EvaluationHeartbeat(
            downstream=downstream,
            matrix_builder=builder,
            evaluator=evaluator,
            interval_bars=1,
            asset="QQQ",
            manifest_repository=repository,
        )
        heartbeat.enable()

        try:
            await heartbeat.process_bar(_information_bar(0))
            for _ in range(100):
                if repository.write_started.is_set():
                    break
                await asyncio.sleep(0.01)
            self.assertTrue(repository.write_started.is_set())

            await asyncio.wait_for(
                heartbeat.process_bar(_information_bar(1)),
                timeout=0.25,
            )
            self.assertEqual(heartbeat.completed_bar_count, 2)
        finally:
            repository.release_write.set()
            await asyncio.wait_for(heartbeat.shutdown(), timeout=2.0)

        self.assertGreaterEqual(len(repository.persisted_manifests), 1)
        self.assertTrue(repository.writer_thread_ids)
        self.assertTrue(
            all(
                thread_id != event_loop_thread_id
                for thread_id in repository.writer_thread_ids
            )
        )

        await asyncio.sleep(0)
        lingering_tasks = [
            task
            for task in asyncio.all_tasks()
            if task not in existing_tasks and not task.done()
        ]
        self.assertEqual(lingering_tasks, [])


class _CumulativeHistoricalClient(HistoricalDataClient):
    def __init__(self, ticks: list[dict[str, Any]]) -> None:
        self._ticks = [dict(tick) for tick in ticks]
        self.requested_counts: list[int] = []

    async def fetch_historical_ticks(
        self,
        symbol: str,
        target_count: int,
        end_timestamp_ms: int,
    ) -> AsyncIterator[Mapping[str, Any]]:
        del symbol
        self.requested_counts.append(target_count)
        eligible_ticks = [
            tick
            for tick in self._ticks
            if int(tick["t"]) <= end_timestamp_ms
        ]
        for tick in sorted(
            eligible_ticks,
            key=lambda item: int(item["t"]),
            reverse=True,
        )[:target_count]:
            yield dict(tick)


class _RecordingReadyProcessor:
    def __init__(self, ready_after_ticks: int) -> None:
        self.ready_after_ticks = ready_after_ticks
        self.ticks: list[dict[str, Any]] = []

    @property
    def is_ready(self) -> bool:
        return len(self.ticks) >= self.ready_after_ticks

    @property
    def last_processed_time(self) -> float:
        return float(len(self.ticks))

    async def process_tick(self, tick: Mapping[str, Any]) -> None:
        self.ticks.append(dict(tick))


class _RecordingPipelineFactory:
    def __init__(self, ready_after_ticks: int) -> None:
        self.ready_after_ticks = ready_after_ticks
        self.processors: list[_RecordingReadyProcessor] = []

    def __call__(self) -> InformationPipeline:
        processor = _RecordingReadyProcessor(self.ready_after_ticks)
        self.processors.append(processor)
        return InformationPipeline(
            tick_processor=processor,
            processors=(processor,),
        )


class _BlockingManifestRepository(AlphaManifestRepository):
    def __init__(self) -> None:
        self.write_started = threading.Event()
        self.release_write = threading.Event()
        self.writer_thread_ids: list[int] = []
        self.persisted_manifests: list[pd.DataFrame] = []

    def _initialize_schema(self) -> None:
        return None

    def upsert_manifest(self, asset: str, manifest_df: pd.DataFrame) -> None:
        del asset
        self.writer_thread_ids.append(threading.get_ident())
        self.write_started.set()
        self.release_write.wait(timeout=2.0)
        self.persisted_manifests.append(manifest_df.copy(deep=True))

    def get_active_patterns(self, asset: str) -> list[dict]:
        del asset
        return []


def _tick(timestamp: int) -> dict[str, Any]:
    return {
        "p": 100.0 + timestamp,
        "s": 1,
        "t": timestamp,
    }


def _information_bar(bar_id: int) -> dict[str, Any]:
    price = 100.0 + bar_id
    return {
        "bar_id": bar_id,
        "open": price,
        "high": price,
        "low": price,
        "close": price,
        "volume": 10.0,
        "cumulative_delta": 10.0,
        "tick_count": 1,
        "source_processor": "dynamic_volume",
    }


def _matrix_packet(bar: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "bar_id": int(bar["bar_id"]),
        "source_processor": str(bar["source_processor"]),
        "Z_price_v2": 0.0,
    }


def _surviving_manifest() -> pd.DataFrame:
    return pd.DataFrame.from_records(
        [
            {
                "serial_number": "SR_price__delta",
                "depth": 2,
                "oos_win_rate": 0.75,
                "oos_net_edge": 1.5,
                "oos_standard_error": 0.1,
            }
        ]
    )


if __name__ == "__main__":
    unittest.main()
