"""
Agnostic liveness supervision for
asynchronous Market OS components.
"""

from __future__ import annotations

import asyncio
from math import isfinite
from numbers import Real
from typing import Callable

from core_shared.system_logger import get_system_logger


Sensor = Callable[[], tuple[bool, str]]

logger = get_system_logger(__name__)


class SystemWatchdog:
    """Poll injected health sensors and emit only health-transition telemetry."""

    def __init__(self, sensors: dict[str, Sensor]) -> None:
        if not isinstance(sensors, dict):
            raise TypeError("sensors must be a dictionary.")

        self._sensors: dict[str, Sensor] = {}
        for sensor_name, sensor in sensors.items():
            if not isinstance(sensor_name, str) or not sensor_name.strip():
                raise ValueError("sensor names must be non-empty strings.")
            if not callable(sensor):
                raise TypeError(f"sensor {sensor_name!r} must be callable.")
            self._sensors[sensor_name.strip()] = sensor

        # Sensors are presumed healthy until an observation proves otherwise.
        self._health_state = {sensor_name: True for sensor_name in self._sensors}
        self._stop_event = asyncio.Event()
        self._running = False

    async def start(self, check_interval: float = 0.5) -> None:
        """Evaluate sensors until stopped, logging only DOWN/RECOVERED edges."""

        interval = _validate_check_interval(check_interval)
        if self._running:
            raise RuntimeError("SystemWatchdog is already running.")

        self._stop_event.clear()
        self._running = True
        try:
            while not self._stop_event.is_set():
                self._evaluate_sensors()
                if self._stop_event.is_set():
                    break

                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=interval,
                    )
                except asyncio.TimeoutError:
                    continue
        finally:
            self._running = False

    def stop(self) -> None:
        """Request prompt termination of the active watchdog loop."""

        self._stop_event.set()

    @property
    def is_running(self) -> bool:
        return self._running

    def _evaluate_sensors(self) -> None:
        for sensor_name, sensor in self._sensors.items():
            is_healthy, status_message = _read_sensor(sensor)
            was_healthy = self._health_state[sensor_name]

            if was_healthy and not is_healthy:
                logger.warning(
                    f"Watchdog Alert | {sensor_name} DOWN | {status_message}"
                )
            if not was_healthy and is_healthy:
                logger.info(f"Watchdog Alert | {sensor_name} RECOVERED")

            self._health_state[sensor_name] = is_healthy


def _read_sensor(sensor: Sensor) -> tuple[bool, str]:
    try:
        result = sensor()
        if not isinstance(result, tuple) or len(result) != 2:
            raise TypeError("sensor must return a (bool, str) tuple.")
        is_healthy, status_message = result
        if not isinstance(is_healthy, bool):
            raise TypeError("sensor health value must be bool.")
        if not isinstance(status_message, str):
            raise TypeError("sensor status message must be str.")
        return is_healthy, status_message
    except Exception as exc:
        return False, f"sensor failure: {exc}"


def _validate_check_interval(check_interval: float) -> float:
    if (
        not isinstance(check_interval, Real)
        or isinstance(check_interval, bool)
        or not isfinite(float(check_interval))
        or float(check_interval) <= 0.0
    ):
        raise ValueError("check_interval must be a positive finite number.")
    return float(check_interval)


__all__ = ["Sensor", "SystemWatchdog"]
