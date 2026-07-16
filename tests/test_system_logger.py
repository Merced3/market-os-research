from __future__ import annotations

import logging
from pathlib import Path
import sys
import tempfile
import unittest
from uuid import uuid4


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core_shared.system_logger import get_system_logger  # noqa: E402


class SystemLoggerTests(unittest.TestCase):
    def test_system_logger_is_file_only_idempotent_and_append_only(self) -> None:
        logger_name = f"market_os.test.{uuid4().hex}"

        with tempfile.TemporaryDirectory() as temp_directory:
            log_path = Path(temp_directory) / "telemetry.log"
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
                for handler in tuple(logger.handlers):
                    logger.removeHandler(handler)
                    handler.close()


if __name__ == "__main__":
    unittest.main()
