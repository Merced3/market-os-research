from __future__ import annotations

import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import core_shared.watchdog as watchdog_module  # noqa: E402
from core_shared.watchdog import SystemWatchdog  # noqa: E402


class SystemWatchdogTests(unittest.IsolatedAsyncioTestCase):
    async def test_sensor_logs_one_down_edge_and_one_recovery_edge(self) -> None:
        health = {"value": (False, "stale")}
        watchdog: SystemWatchdog

        def sensor() -> tuple[bool, str]:
            watchdog.stop()
            return health["value"]

        watchdog = SystemWatchdog({"network_feed": sensor})

        with patch.object(watchdog_module.logger, "warning") as warning, patch.object(
            watchdog_module.logger,
            "info",
        ) as info:
            await watchdog.start(check_interval=0.001)
            warning.assert_called_once_with(
                "Watchdog Alert | network_feed DOWN | stale"
            )
            info.assert_not_called()

            await watchdog.start(check_interval=0.001)
            warning.assert_called_once()
            info.assert_not_called()

            health["value"] = (True, "ok")
            await watchdog.start(check_interval=0.001)
            warning.assert_called_once()
            info.assert_called_once_with(
                "Watchdog Alert | network_feed RECOVERED"
            )


if __name__ == "__main__":
    unittest.main()
