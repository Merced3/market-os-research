from __future__ import annotations

import logging
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core_shared.system_logger import (  # noqa: E402
    DISABLE_FILE_LOGGING_ENV_VAR,
    configure_system_logging,
    get_system_logger,
)


class SystemLoggerTests(unittest.TestCase):
    def test_default_logger_uses_null_handler_when_file_logging_disabled(
        self,
    ) -> None:
        logger = get_system_logger(f"market_os.test.{uuid4().hex}")
        try:
            self.assertFalse(logger.propagate)
            self.assertEqual(len(logger.handlers), 1)
            self.assertIs(type(logger.handlers[0]), logging.NullHandler)
        finally:
            _close_logger_handlers(logger)

    def test_dynamic_default_route_switches_between_isolated_files(self) -> None:
        logger_name = f"market_os.test.{uuid4().hex}"

        with tempfile.TemporaryDirectory() as temp_directory:
            live_path = Path(temp_directory) / "live" / "telemetry.log"
            simulation_path = (
                Path(temp_directory) / "simulation" / "sim_telemetry.log"
            )
            logger: logging.Logger

            try:
                with patch.dict(
                    os.environ,
                    {DISABLE_FILE_LOGGING_ENV_VAR: "0"},
                ):
                    configure_system_logging(str(live_path))
                    logger = get_system_logger(logger_name)
                    logger.info("live-only record")
                    _flush_logger_handlers(logger)

                    configure_system_logging(str(simulation_path))
                    logger.info("simulation-only record")
                    _flush_logger_handlers(logger)

                self.assertIn(
                    "live-only record",
                    live_path.read_text(encoding="utf-8"),
                )
                self.assertNotIn(
                    "simulation-only record",
                    live_path.read_text(encoding="utf-8"),
                )
                self.assertIn(
                    "simulation-only record",
                    simulation_path.read_text(encoding="utf-8"),
                )
            finally:
                configure_system_logging()
                if "logger" in locals():
                    _close_logger_handlers(logger)

    def test_system_logger_is_file_only_idempotent_and_append_only(self) -> None:
        logger_name = f"market_os.test.{uuid4().hex}"

        with tempfile.TemporaryDirectory() as temp_directory:
            log_path = Path(temp_directory) / "nested" / "telemetry.log"
            logger = get_system_logger(logger_name, str(log_path))
            try:
                logger.warning("first dead letter")
                same_logger = get_system_logger(logger_name, str(log_path))
                same_logger.warning("second dead letter")
                for handler in logger.handlers:
                    handler.flush()

                self.assertIs(logger, same_logger)
                self.assertFalse(logger.propagate)
                self.assertEqual(len(logger.handlers), 1)
                self.assertIsInstance(logger.handlers[0], logging.FileHandler)
                self.assertNotEqual(type(logger.handlers[0]), logging.StreamHandler)
                contents = log_path.read_text(encoding="utf-8")
                self.assertIn("first dead letter", contents)
                self.assertIn("second dead letter", contents)
            finally:
                _close_logger_handlers(logger)


def _flush_logger_handlers(logger: logging.Logger) -> None:
    for handler in logger.handlers:
        handler.flush()


def _close_logger_handlers(logger: logging.Logger) -> None:
    for handler in tuple(logger.handlers):
        logger.removeHandler(handler)
        handler.close()


if __name__ == "__main__":
    unittest.main()
