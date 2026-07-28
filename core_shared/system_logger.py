"""Centralized file-only telemetry for Market OS runtime components.

This module intentionally configures no console handlers. Runtime components
can record dead letters and structural faults without interrupting high-speed
terminal views or ingestion status output.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from threading import RLock
from typing import Optional


_LOGGER_CONFIGURATION_LOCK = RLock()
_TELEMETRY_HANDLER_MARKER = "_market_os_telemetry_handler"
_LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"
DEFAULT_SYSTEM_LOG_FILE = "data/telemetry.log"
DISABLE_FILE_LOGGING_ENV_VAR = "MARKET_OS_DISABLE_FILE_LOGGING"
_default_log_file = DEFAULT_SYSTEM_LOG_FILE
_default_routed_logger_names: set[str] = set()


def get_system_logger(
    name: str,
    log_file: Optional[str] = None,
) -> logging.Logger:
    """Return a file-only logger, defaulting to ``data/telemetry.log``."""

    logger_name = _require_nonempty_string(name, "name")
    logger = logging.getLogger(logger_name)

    with _LOGGER_CONFIGURATION_LOCK:
        follows_default_route = log_file is None
        if follows_default_route:
            _default_routed_logger_names.add(logger_name)
            log_path = _resolve_log_path(_default_log_file)
        else:
            _default_routed_logger_names.discard(logger_name)
            log_path = _resolve_log_path(
                _require_nonempty_string(log_file, "log_file")
            )

        _configure_logger(
            logger,
            log_path,
            use_null_handler=(
                follows_default_route and _file_logging_is_disabled()
            ),
        )

    return logger


def configure_system_logging(log_file: Optional[str] = None) -> None:
    """Route every default system logger to one file or the standard default."""

    configured_path = _resolve_log_path(
        DEFAULT_SYSTEM_LOG_FILE
        if log_file is None
        else _require_nonempty_string(log_file, "log_file")
    )

    global _default_log_file
    with _LOGGER_CONFIGURATION_LOCK:
        _default_log_file = str(configured_path)
        use_null_handler = _file_logging_is_disabled()
        for logger_name in tuple(_default_routed_logger_names):
            _configure_logger(
                logging.getLogger(logger_name),
                configured_path,
                use_null_handler=use_null_handler,
            )


def _configure_logger(
    logger: logging.Logger,
    log_path: Path,
    *,
    use_null_handler: bool,
) -> None:
    logger.setLevel(logging.INFO)
    logger.propagate = False

    for handler in tuple(logger.handlers):
        if not getattr(handler, _TELEMETRY_HANDLER_MARKER, False):
            continue
        if _handler_matches_route(handler, log_path, use_null_handler):
            return
        logger.removeHandler(handler)
        handler.close()

    if use_null_handler:
        handler: logging.Handler = logging.NullHandler()
    else:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(
            log_path,
            mode="a",
            encoding="utf-8",
            delay=True,
        )
        handler.setFormatter(logging.Formatter(_LOG_FORMAT))

    handler.setLevel(logging.INFO)
    setattr(handler, _TELEMETRY_HANDLER_MARKER, True)
    logger.addHandler(handler)


def _handler_matches_route(
    handler: logging.Handler,
    log_path: Path,
    use_null_handler: bool,
) -> bool:
    if use_null_handler:
        return type(handler) is logging.NullHandler
    return (
        isinstance(handler, logging.FileHandler)
        and Path(handler.baseFilename) == log_path
    )


def _resolve_log_path(log_file: str) -> Path:
    return Path(log_file).resolve()


def _file_logging_is_disabled() -> bool:
    raw_value = os.environ.get(DISABLE_FILE_LOGGING_ENV_VAR, "")
    return raw_value.strip().lower() in {"1", "true", "yes", "on"}


def _require_nonempty_string(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string.")
    return value.strip()


__all__ = [
    "DEFAULT_SYSTEM_LOG_FILE",
    "DISABLE_FILE_LOGGING_ENV_VAR",
    "configure_system_logging",
    "get_system_logger",
]
