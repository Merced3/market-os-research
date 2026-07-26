from __future__ import annotations

import asyncio
from contextlib import redirect_stdout
import io
import math
from pathlib import Path
import sys
from typing import Any, AsyncIterator, Mapping
import unittest
from unittest.mock import AsyncMock, patch


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_stream import HistoricalDataClient, TickDeque  # noqa: E402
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

        result = await harness.warm_boot_pipeline(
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

        result = await harness.warm_boot_pipeline(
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

        self.assertFalse(default_args.fuzz)
        self.assertFalse(default_args.simulate_stall)
        self.assertTrue(fuzz_args.fuzz)
        self.assertEqual(stress_args.mode, "stress_test")
        self.assertTrue(stress_args.fuzz)
        self.assertTrue(stall_args.simulate_stall)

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
                ]
            )

        simulate_mode.assert_awaited_once_with(
            "SPY",
            harness.DEFAULT_PROVIDER,
            fuzz=True,
            simulate_stall=True,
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

    def __call__(self) -> harness.InformationPipeline:
        processor = _RecordingReadyProcessor(self.ready_after_ticks)
        self.processors.append(processor)
        return harness.InformationPipeline(
            tick_processor=processor,
            processors=(processor,),
        )


def _tick(timestamp: int) -> dict[str, Any]:
    return {
        "p": 100.0 + timestamp,
        "s": 1,
        "t": timestamp,
    }


if __name__ == "__main__":
    unittest.main()
