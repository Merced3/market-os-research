"""Concrete market-data provider adapters for Market OS ingestion."""

from __future__ import annotations

import inspect
import json
import logging
import os
from typing import Any, AsyncIterator, List, Mapping, Optional, Sequence

from data_stream import (
    BaseTradeStreamer,
    DataStreamError,
    normalize_symbol,
    normalize_trade_tick,
)


POLYGON_STOCKS_WS_URL = "wss://socket.polygon.io/stocks"
POLYGON_EVENT_PREFIX = "T"

PROVIDER_ENV_VAR = "MARKET_OS_DATA_PROVIDER"
TARGET_SYMBOL_ENV_VAR = "MARKET_OS_TARGET_SYMBOL"
POLYGON_API_KEY_ENV_VAR = "POLYGON_API_KEY"
POLYGON_WS_URL_ENV_VAR = "POLYGON_WS_URL"

DEFAULT_DATA_PROVIDER = "polygon"
DEFAULT_TARGET_SYMBOL = "QQQ"


class PolygonTradeStreamer(BaseTradeStreamer):
    """Polygon websocket provider adapter."""

    def __init__(
        self,
        api_key: Optional[str] = None,
        symbol: Optional[str] = None,
        websocket_url: Optional[str] = None,
        logger: Optional[logging.Logger] = None,
        environ: Optional[Mapping[str, str]] = None,
    ) -> None:
        env = _resolve_environ(environ)
        resolved_symbol = _resolve_target_symbol(symbol=symbol, environ=env)

        super().__init__(symbol=resolved_symbol, logger=logger)

        self.api_key = _resolve_required_value(
            explicit_value=api_key,
            environ=env,
            env_var=POLYGON_API_KEY_ENV_VAR,
            label="Polygon API key",
        )
        if not self.api_key:
            raise DataStreamError(
                f"Polygon API key must be provided or {POLYGON_API_KEY_ENV_VAR} must be set."
            )

        self.websocket_url = (
            _clean_value(websocket_url)
            or _env_value(env, POLYGON_WS_URL_ENV_VAR)
            or POLYGON_STOCKS_WS_URL
        )
        self.websocket: Any = None

    async def connect(self) -> None:
        try:
            import websockets
        except ImportError as exc:
            raise DataStreamError(
                "The `websockets` package is required for Polygon ingestion."
            ) from exc

        self.websocket = await websockets.connect(
            self.websocket_url,
            ping_interval=20,
            ping_timeout=20,
            max_queue=None,
            open_timeout=20,
        )

    async def authenticate(self) -> None:
        if self.websocket is None:
            raise DataStreamError("Polygon websocket is not connected.")
        await self.websocket.send(
            json.dumps({"action": "auth", "params": self.api_key})
        )

    async def subscribe(self, symbol: str) -> None:
        if self.websocket is None:
            raise DataStreamError("Polygon websocket is not connected.")
        await self.websocket.send(
            json.dumps(
                {
                    "action": "subscribe",
                    "params": polygon_trade_channel(symbol),
                }
            )
        )

    async def disconnect(self) -> None:
        if self.websocket is None:
            return
        close = getattr(self.websocket, "close", None)
        if close is not None:
            result = close()
            if inspect.isawaitable(result):
                await result
        self.websocket = None

    async def raw_messages(self) -> AsyncIterator[Any]:
        if self.websocket is None:
            raise DataStreamError("Polygon websocket is not connected.")
        async for message in self.websocket:
            yield message

    def extract_trade_ticks(self, raw_message: Any) -> List[dict[str, Any]]:
        return extract_polygon_trade_ticks(raw_message)

    def message_event_count(self, raw_message: Any) -> int:
        try:
            return _payload_event_count(_decode_payload(raw_message))
        except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
            return 0


def polygon_trade_channel(symbol: str) -> str:
    return f"{POLYGON_EVENT_PREFIX}.{normalize_symbol(symbol)}"


async def authenticate_and_subscribe_polygon(
    websocket: Any,
    api_key: str,
    symbol: str,
) -> None:
    """Send Polygon auth and subscription commands to an open websocket."""

    if not api_key:
        raise DataStreamError("Polygon API key must not be empty.")

    await websocket.send(json.dumps({"action": "auth", "params": api_key}))
    await websocket.send(
        json.dumps(
            {
                "action": "subscribe",
                "params": polygon_trade_channel(symbol),
            }
        )
    )


def extract_polygon_trade_ticks(raw_message: Any) -> List[dict[str, Any]]:
    """Parse one Polygon payload into strict `{p, s, t}` ticks."""

    return _extract_polygon_trade_ticks_from_payload(_decode_payload(raw_message))


def create_trade_streamer_from_env(
    provider_name: Optional[str] = None,
    symbol: Optional[str] = None,
    environ: Optional[Mapping[str, str]] = None,
) -> BaseTradeStreamer:
    """Create an active provider adapter from runtime/env configuration."""

    env = _resolve_environ(environ)
    resolved_provider = (
        _clean_value(provider_name)
        or _env_value(env, PROVIDER_ENV_VAR)
        or DEFAULT_DATA_PROVIDER
    ).lower()

    if resolved_provider not in PROVIDER_REGISTRY:
        raise DataStreamError(f"unsupported data provider: {resolved_provider}")

    provider_cls = PROVIDER_REGISTRY[resolved_provider]
    return provider_cls(symbol=symbol, environ=env)


def _resolve_environ(environ: Optional[Mapping[str, str]]) -> Mapping[str, str]:
    return os.environ if environ is None else environ


def _resolve_target_symbol(
    symbol: Optional[str],
    environ: Mapping[str, str],
) -> str:
    resolved_symbol = (
        _clean_value(symbol)
        or _env_value(environ, TARGET_SYMBOL_ENV_VAR)
        or DEFAULT_TARGET_SYMBOL
    )
    if not resolved_symbol:
        raise DataStreamError(
            f"symbol must be provided or {TARGET_SYMBOL_ENV_VAR} must be set."
        )
    return resolved_symbol


def _resolve_required_value(
    explicit_value: Optional[str],
    environ: Mapping[str, str],
    env_var: str,
    label: str,
) -> str:
    resolved_value = _clean_value(explicit_value) or _env_value(environ, env_var)
    if not resolved_value:
        raise DataStreamError(
            f"{label} must be provided or {env_var} must be set."
        )
    return resolved_value


def _env_value(environ: Mapping[str, str], env_var: str) -> Optional[str]:
    return _clean_value(environ.get(env_var))


def _clean_value(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned or None


def _decode_payload(raw_message: Any) -> Any:
    if isinstance(raw_message, bytes):
        raw_message = raw_message.decode("utf-8")
    if isinstance(raw_message, str):
        return json.loads(raw_message)
    return raw_message


def _extract_polygon_trade_ticks_from_payload(payload: Any) -> List[dict[str, Any]]:
    if isinstance(payload, Mapping):
        messages: Sequence[Any] = (payload,)
    elif isinstance(payload, Sequence):
        messages = payload
    else:
        return []

    ticks: List[dict[str, Any]] = []
    for message in messages:
        if isinstance(message, Mapping) and message.get("ev") == POLYGON_EVENT_PREFIX:
            try:
                ticks.append(
                    normalize_trade_tick(
                        {
                            "p": message["p"],
                            "s": message["s"],
                            "t": message["t"],
                        }
                    )
                )
            except KeyError as exc:
                raise DataStreamError(
                    f"Polygon trade event missing required field: {exc}"
                ) from exc

    return ticks


def _payload_event_count(payload: Any) -> int:
    if isinstance(payload, Mapping):
        return 1
    if isinstance(payload, Sequence):
        return len(payload)
    return 0


PROVIDER_REGISTRY = {
    "polygon": PolygonTradeStreamer,
}


__all__ = [
    "DEFAULT_DATA_PROVIDER",
    "DEFAULT_TARGET_SYMBOL",
    "POLYGON_API_KEY_ENV_VAR",
    "POLYGON_EVENT_PREFIX",
    "POLYGON_STOCKS_WS_URL",
    "POLYGON_WS_URL_ENV_VAR",
    "PROVIDER_ENV_VAR",
    "PROVIDER_REGISTRY",
    "TARGET_SYMBOL_ENV_VAR",
    "PolygonTradeStreamer",
    "authenticate_and_subscribe_polygon",
    "create_trade_streamer_from_env",
    "extract_polygon_trade_ticks",
    "polygon_trade_channel",
]
