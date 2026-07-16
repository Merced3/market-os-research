from __future__ import annotations

import asyncio
import math
from pathlib import Path
import sys
import unittest
from unittest.mock import AsyncMock, patch


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from tools import live_data  # noqa: E402


class LiveDataFuzzTests(unittest.IsolatedAsyncioTestCase):
    def test_parser_defaults_fuzz_off_and_accepts_flag(self) -> None:
        default_args = live_data.build_parser().parse_args([])
        fuzz_args = live_data.build_parser().parse_args(
            ["--mode", "simulate", "--fuzz"]
        )
        stress_args = live_data.build_parser().parse_args(
            ["--mode", "stress_test", "--fuzz"]
        )

        self.assertFalse(default_args.fuzz)
        self.assertTrue(fuzz_args.fuzz)
        self.assertEqual(stress_args.mode, "stress_test")
        self.assertTrue(stress_args.fuzz)

    def test_independent_mutations_can_poison_the_same_tick(self) -> None:
        tick = {"p": 100.0, "s": 25, "t": 1_000_000}

        with patch.object(
            live_data.random,
            "random",
            side_effect=(0.01, 0.75, 0.01, 0.75, 0.01),
        ), patch.object(
            live_data.random,
            "uniform",
            return_value=0.50,
        ), patch.object(
            live_data.random,
            "randint",
            side_effect=(17, 30),
        ):
            mutated = live_data._apply_fuzz_mutations(tick)

        self.assertEqual(tick, {"p": 100.0, "s": 25, "t": 1_000_000})
        self.assertEqual(mutated["p"], 50.0)
        self.assertEqual(mutated["s"], -17)
        self.assertEqual(mutated["t"], 970_000)

    async def test_synthetic_generator_can_emit_nan_price_corruption(self) -> None:
        stop_event = asyncio.Event()
        generator = live_data._synthetic_tick_generator(stop_event, fuzz=True)

        with patch.object(
            live_data.random,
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
            live_data,
            "load_project_env",
            return_value=None,
        ), patch.object(
            live_data,
            "_apply_cli_environment",
        ), patch.object(
            live_data,
            "run_simulate_mode",
            new_callable=AsyncMock,
        ) as simulate_mode:
            await live_data.async_main(
                ["--mode", "simulate", "--symbol", "SPY", "--fuzz"]
            )

        simulate_mode.assert_awaited_once_with(
            "SPY",
            live_data.DEFAULT_PROVIDER,
            fuzz=True,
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
            live_data,
            "_synthetic_tick_generator",
            new=mocked_ticks,
        ):
            await live_data.run_stress_test_mode("QQQ", fuzz=True)

        self.assertTrue(observed["fuzz"])
        self.assertTrue(observed["stop_event"].is_set())

    async def test_async_main_routes_fuzz_flag_to_stress_mode(self) -> None:
        with patch.object(
            live_data,
            "load_project_env",
            return_value=None,
        ), patch.object(
            live_data,
            "_apply_cli_environment",
        ), patch.object(
            live_data,
            "run_stress_test_mode",
            new_callable=AsyncMock,
        ) as stress_mode:
            await live_data.async_main(
                ["--mode", "stress_test", "--symbol", "SPY", "--fuzz"]
            )

        stress_mode.assert_awaited_once_with("SPY", fuzz=True)


if __name__ == "__main__":
    unittest.main()
