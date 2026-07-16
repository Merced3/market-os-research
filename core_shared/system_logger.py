"""Centralized file-only telemetry for Market OS runtime components.

This module intentionally configures no console handlers. Runtime components
can record dead letters and structural faults without interrupting high-speed
terminal views or ingestion status output.
"""

from __future__ import annotations

import logging
from pathlib import Path
from threading import RLock


_LOGGER_CONFIGURATION_LOCK = RLock()
_TELEMETRY_HANDLER_MARKER = "_market_os_telemetry_handler"
_LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"


def get_system_logger(
    name: str,
    log_file: str = "telemetry.log",
) -> logging.Logger:
    """Return a non-propagating logger backed only by an append-only file."""

    logger_name = _require_nonempty_string(name, "name")
    log_path = Path(_require_nonempty_string(log_file, "log_file")).resolve()
    logger = logging.getLogger(logger_name)

    with _LOGGER_CONFIGURATION_LOCK:
        logger.setLevel(logging.INFO)
        logger.propagate = False

        for handler in tuple(logger.handlers):
            if not getattr(handler, _TELEMETRY_HANDLER_MARKER, False):
                continue
            if (
                isinstance(handler, logging.FileHandler)
                and Path(handler.baseFilename) == log_path
            ):
                return logger
            logger.removeHandler(handler)
            handler.close()

        file_handler = logging.FileHandler(
            log_path,
            mode="a",
            encoding="utf-8",
            delay=True,
        )
        file_handler.setLevel(logging.INFO)
        file_handler.setFormatter(logging.Formatter(_LOG_FORMAT))
        setattr(file_handler, _TELEMETRY_HANDLER_MARKER, True)
        logger.addHandler(file_handler)

    return logger


def _require_nonempty_string(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string.")
    return value.strip()


__all__ = ["get_system_logger"]
