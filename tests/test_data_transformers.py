from __future__ import annotations

import os
from pathlib import Path
import sys
import unittest


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_transformers import RollingStatisticalTransformer  # noqa: E402


class RollingStatisticalTransformerTests(unittest.IsolatedAsyncioTestCase):
    async def test_bootstrap_phase_exports_neutral_z_scores(self) -> None:
        packets: list[dict] = []
        transformer = RollingStatisticalTransformer(
            sink=packets,
            lookback_scales=[2, 3],
        )
        self.assertFalse(transformer.is_ready)

        await transformer.process_bar(_bar(0, open_price=100.0, close=101.0))
        self.assertFalse(transformer.is_ready)

        self.assertEqual(
            packets,
            [
                {
                    "bar_id": 0,
                    "source_processor": "dynamic_volume",
                    "Z_price_v2": 0.0,
                    "Z_delta_v2": 0.0,
                    "Z_ticks_v2": 0.0,
                    "Z_price_v3": 0.0,
                    "Z_delta_v3": 0.0,
                    "Z_ticks_v3": 0.0,
                }
            ],
        )

    async def test_z_scores_use_existing_window_before_update(self) -> None:
        packets: list[dict] = []
        transformer = RollingStatisticalTransformer(
            sink=packets,
            lookback_scales=[2],
        )

        await transformer.process_bar(
            _bar(
                0,
                open_price=100.0,
                close=101.0,
                cumulative_delta=10.0,
                tick_count=2,
            )
        )
        await transformer.process_bar(
            _bar(
                1,
                open_price=100.0,
                close=103.0,
                cumulative_delta=20.0,
                tick_count=4,
            )
        )
        self.assertTrue(transformer.is_ready)
        await transformer.process_bar(
            _bar(
                2,
                open_price=100.0,
                close=105.0,
                cumulative_delta=5.0,
                tick_count=7,
            )
        )

        self.assertEqual(packets[0]["Z_price_v2"], 0.0)
        self.assertEqual(packets[1]["Z_price_v2"], 0.0)
        self.assertAlmostEqual(packets[2]["Z_price_v2"], 3.0)
        self.assertAlmostEqual(packets[2]["Z_delta_v2"], -2.0)
        self.assertAlmostEqual(packets[2]["Z_ticks_v2"], 4.0)

    async def test_async_sink_receives_single_packet_payload(self) -> None:
        received: list[dict] = []

        async def sink(packet: dict) -> None:
            received.append(packet)

        transformer = RollingStatisticalTransformer(
            sink=sink,
            lookback_scales=[2],
        )

        await transformer.process_bar(_bar(5, open_price=99.0, close=100.0))

        self.assertEqual(len(received), 1)
        self.assertEqual(received[0]["bar_id"], 5)
        self.assertEqual(received[0]["source_processor"], "dynamic_volume")

    def test_rejects_duplicate_or_invalid_lookback_scales(self) -> None:
        with self.assertRaises(ValueError):
            RollingStatisticalTransformer(sink=[], lookback_scales=[20, 20])

        with self.assertRaises(ValueError):
            RollingStatisticalTransformer(sink=[], lookback_scales=[0])


def _bar(
    bar_id: int,
    open_price: float,
    close: float,
    cumulative_delta: float = 0.0,
    tick_count: int = 1,
) -> dict:
    return {
        "bar_id": bar_id,
        "open": open_price,
        "high": max(open_price, close),
        "low": min(open_price, close),
        "close": close,
        "volume": 100.0,
        "cumulative_delta": cumulative_delta,
        "tick_count": tick_count,
        "source_processor": "dynamic_volume",
    }


if __name__ == "__main__":
    unittest.main()
