"""Concrete market-data provider adapters for Market OS ingestion."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import inspect
import json
import logging
import os
import threading
from typing import (
    Any,
    AsyncIterator,
    Callable,
    List,
    Mapping,
    Optional,
    Sequence,
)
from urllib.parse import parse_qs, quote, urlsplit

from core_shared.config import POLYGON_MESSAGE_QUEUE_MAXSIZE
from data_stream import (
    BaseTradeStreamer,
    DataStreamError,
    HistoricalDataClient,
    PROVIDER_EVIDENCE_KEY,
    normalize_symbol,
    normalize_trade_tick,
)


POLYGON_STOCKS_WS_URL = "wss://socket.polygon.io/stocks"
POLYGON_REST_API_URL = "https://api.polygon.io"
POLYGON_EVENT_PREFIX = "T"
POLYGON_REST_MAX_PAGE_SIZE = 50_000
POLYGON_REST_TIMEOUT_SECONDS = 30.0

PROVIDER_ENV_VAR = "MARKET_OS_DATA_PROVIDER"
TARGET_SYMBOL_ENV_VAR = "MARKET_OS_TARGET_SYMBOL"
POLYGON_API_KEY_ENV_VAR = "POLYGON_API_KEY"
POLYGON_WS_URL_ENV_VAR = "POLYGON_WS_URL"
ALPACA_API_KEY_ENV_VAR = "ALPACA_API_KEY"
ALPACA_SECRET_KEY_ENV_VAR = "ALPACA_SECRET_KEY"

DEFAULT_DATA_PROVIDER = "polygon"
DEFAULT_TARGET_SYMBOL = "QQQ"
MASSIVE_POLYGON_PROVIDER_ID = "massive_polygon"

_ALPACA_STOP_SENTINEL = object()


class PolygonHistoryClient(HistoricalDataClient):
    """Asynchronous Polygon tick-level historical trade adapter."""

    def __init__(
        self,
        api_key: Optional[str] = None,
        rest_api_url: Optional[str] = None,
        environ: Optional[Mapping[str, str]] = None,
        session_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        env = _resolve_environ(environ)
        self.api_key = _resolve_required_value(
            explicit_value=api_key,
            environ=env,
            env_var=POLYGON_API_KEY_ENV_VAR,
            label="Polygon API key",
        )
        self.rest_api_url = (
            _clean_value(rest_api_url) or POLYGON_REST_API_URL
        ).rstrip("/")
        self._session_factory = (
            session_factory or _create_polygon_rest_session
        )
        if not callable(self._session_factory):
            raise DataStreamError("session_factory must be callable.")

    async def fetch_historical_ticks(
        self,
        symbol: str,
        target_count: int,
        end_timestamp_ms: int,
    ) -> AsyncIterator[Mapping[str, Any]]:
        """Yield exactly `target_count` Polygon trades in reverse chronology."""

        normalized_symbol = normalize_symbol(symbol)
        _validate_historical_request(target_count, end_timestamp_ms)

        endpoint = (
            f"{self.rest_api_url}/v3/trades/"
            f"{quote(normalized_symbol, safe='')}"
        )
        request_params: Mapping[str, Any] = {
            "apiKey": self.api_key,
            "timestamp.lte": end_timestamp_ms * 1_000_000,
            "order": "desc",
            "sort": "timestamp",
            "limit": min(target_count, POLYGON_REST_MAX_PAGE_SIZE),
        }
        yielded_count = 0
        seen_cursors: set[str] = set()

        async with self._session_factory() as session:
            while yielded_count < target_count:
                payload = await self._fetch_page(
                    session=session,
                    endpoint=endpoint,
                    request_params=request_params,
                )
                for trade in _polygon_history_results(payload):
                    if yielded_count >= target_count:
                        break
                    yield _normalize_polygon_historical_trade(trade)
                    yielded_count += 1

                if yielded_count >= target_count:
                    return

                cursor = _polygon_next_cursor(payload)
                if cursor is None:
                    break
                if cursor in seen_cursors:
                    raise DataStreamError(
                        "Polygon historical pagination repeated a cursor."
                    )
                seen_cursors.add(cursor)
                request_params = {
                    "apiKey": self.api_key,
                    "cursor": cursor,
                }

        raise DataStreamError(
            "Polygon historical trades were exhausted after "
            f"{yielded_count} of {target_count} requested ticks."
        )

    async def _fetch_page(
        self,
        session: Any,
        endpoint: str,
        request_params: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        try:
            async with session.get(
                endpoint,
                params=dict(request_params),
            ) as response:
                status = int(response.status)
                if status in (401, 403):
                    raise DataStreamError(
                        "Polygon API key subscription tier does not support "
                        f"historical tick data (HTTP {status})."
                    )
                if status < 200 or status >= 300:
                    response_text = await response.text()
                    raise DataStreamError(
                        "Polygon historical trades request failed with "
                        f"HTTP {status}: {response_text[:500]}"
                    )

                payload = await response.json(content_type=None)
        except asyncio.CancelledError:
            raise
        except DataStreamError:
            raise
        except Exception as exc:
            raise DataStreamError(
                f"Polygon historical trades request failed: {exc}"
            ) from exc

        if not isinstance(payload, Mapping):
            raise DataStreamError(
                "Polygon historical trades response must be a mapping."
            )
        return payload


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
            max_queue=POLYGON_MESSAGE_QUEUE_MAXSIZE,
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

    async def stream_raw_payloads(self) -> AsyncIterator[Any]:
        await self.connect()
        try:
            await self.authenticate()
            await self.subscribe(self.symbol)
            async for message in self.raw_messages():
                yield message
        finally:
            await self.disconnect()

    def extract_trade_ticks(self, raw_message: Any) -> List[dict[str, Any]]:
        return extract_polygon_trade_ticks(raw_message)

    def message_event_count(self, raw_message: Any) -> int:
        try:
            return _payload_event_count(_decode_payload(raw_message))
        except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
            return 0


class AlpacaTradeStreamer(BaseTradeStreamer):
    """Alpaca `alpaca-py` websocket provider adapter."""

    def __init__(
        self,
        api_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        symbol: Optional[str] = None,
        logger: Optional[logging.Logger] = None,
        environ: Optional[Mapping[str, str]] = None,
    ) -> None:
        env = _resolve_environ(environ)
        resolved_symbol = _resolve_target_symbol(symbol=symbol, environ=env)

        super().__init__(symbol=resolved_symbol, logger=logger)

        self.api_key = _resolve_required_value(
            explicit_value=api_key,
            environ=env,
            env_var=ALPACA_API_KEY_ENV_VAR,
            label="Alpaca API key",
        )
        self.secret_key = _resolve_required_value(
            explicit_value=secret_key,
            environ=env,
            env_var=ALPACA_SECRET_KEY_ENV_VAR,
            label="Alpaca secret key",
        )
        self.stream: Any = None
        self._message_queue: Optional[asyncio.Queue[Any]] = None
        self._owner_loop: Optional[asyncio.AbstractEventLoop] = None
        self._stream_thread: Optional[threading.Thread] = None
        self._thread_exception: Optional[BaseException] = None

    async def connect(self) -> None:
        try:
            from alpaca.data.live import StockDataStream
        except ImportError as exc:
            raise DataStreamError(
                "The `alpaca-py` package is required for Alpaca ingestion."
            ) from exc

        self._owner_loop = asyncio.get_running_loop()
        self._message_queue = asyncio.Queue()
        self._thread_exception = None
        self.stream = StockDataStream(
            self.api_key,
            self.secret_key,
            raw_data=False,
        )

    async def authenticate(self) -> None:
        if self.stream is None:
            raise DataStreamError("Alpaca stream is not initialized.")

    async def subscribe(self, symbol: str) -> None:
        if self.stream is None:
            raise DataStreamError("Alpaca stream is not initialized.")
        if self._message_queue is None or self._owner_loop is None:
            raise DataStreamError("Alpaca stream queue is not initialized.")

        self.stream.subscribe_trades(
            self._handle_trade_update,
            normalize_symbol(symbol),
        )
        self._stream_thread = threading.Thread(
            target=self._run_stream,
            name=f"market-os-alpaca-{normalize_symbol(symbol)}",
            daemon=True,
        )
        self._stream_thread.start()

    async def disconnect(self) -> None:
        stream = self.stream
        self.stream = None

        if stream is not None:
            stop = getattr(stream, "stop", None)
            if callable(stop):
                loop = asyncio.get_running_loop()
                try:
                    await loop.run_in_executor(None, stop)
                except Exception as exc:
                    self.logger.debug("Alpaca stream stop raised during shutdown: %s", exc)

        if self._stream_thread is not None and self._stream_thread.is_alive():
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self._stream_thread.join, 5.0)

        self._put_stop_sentinel()

    async def raw_messages(self) -> AsyncIterator[Any]:
        if self._message_queue is None:
            raise DataStreamError("Alpaca stream queue is not initialized.")

        while True:
            message = await self._message_queue.get()
            if message is _ALPACA_STOP_SENTINEL:
                if self._thread_exception is not None:
                    raise DataStreamError(
                        "Alpaca stream stopped unexpectedly."
                    ) from self._thread_exception
                break
            yield message

    async def stream_raw_payloads(self) -> AsyncIterator[Any]:
        try:
            from alpaca.data.live import StockDataStream
        except ImportError as exc:
            raise DataStreamError(
                "The `alpaca-py` package is required for Alpaca raw ingestion."
            ) from exc

        owner_loop = asyncio.get_running_loop()
        raw_queue: asyncio.Queue[Any] = asyncio.Queue()
        raw_stream = StockDataStream(
            self.api_key,
            self.secret_key,
            raw_data=True,
        )
        thread_exception: Optional[BaseException] = None

        async def handle_raw_trade(trade: Any) -> None:
            owner_loop.call_soon_threadsafe(raw_queue.put_nowait, trade)

        def put_stop_sentinel() -> None:
            if owner_loop.is_closed():
                return
            try:
                owner_loop.call_soon_threadsafe(
                    raw_queue.put_nowait,
                    _ALPACA_STOP_SENTINEL,
                )
            except RuntimeError:
                return

        def run_stream() -> None:
            nonlocal thread_exception
            try:
                raw_stream.run()
            except BaseException as exc:
                thread_exception = exc
            finally:
                put_stop_sentinel()

        raw_stream.subscribe_trades(handle_raw_trade, self.symbol)
        stream_thread = threading.Thread(
            target=run_stream,
            name=f"market-os-alpaca-raw-{self.symbol}",
            daemon=True,
        )
        stream_thread.start()

        try:
            while True:
                message = await raw_queue.get()
                if message is _ALPACA_STOP_SENTINEL:
                    if thread_exception is not None:
                        raise DataStreamError(
                            "Alpaca raw stream stopped unexpectedly."
                        ) from thread_exception
                    break
                yield message
        finally:
            stop = getattr(raw_stream, "stop", None)
            if callable(stop):
                loop = asyncio.get_running_loop()
                try:
                    await loop.run_in_executor(None, stop)
                except Exception as exc:
                    self.logger.debug(
                        "Alpaca raw stream stop raised during shutdown: %s",
                        exc,
                    )

            if stream_thread.is_alive():
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(None, stream_thread.join, 5.0)

    def extract_trade_ticks(self, raw_message: Any) -> List[dict[str, Any]]:
        return extract_alpaca_trade_ticks(raw_message)

    def message_event_count(self, raw_message: Any) -> int:
        return len(self.extract_trade_ticks(raw_message))

    async def _handle_trade_update(self, trade: Any) -> None:
        if self._owner_loop is None or self._message_queue is None:
            return
        self._owner_loop.call_soon_threadsafe(self._message_queue.put_nowait, trade)

    def _run_stream(self) -> None:
        stream = self.stream
        if stream is None:
            return

        try:
            stream.run()
        except BaseException as exc:
            self._thread_exception = exc
        finally:
            self._put_stop_sentinel()

    def _put_stop_sentinel(self) -> None:
        if self._owner_loop is None or self._message_queue is None:
            return
        if self._owner_loop.is_closed():
            return
        try:
            self._owner_loop.call_soon_threadsafe(
                self._message_queue.put_nowait,
                _ALPACA_STOP_SENTINEL,
            )
        except RuntimeError:
            return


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
    """Parse Polygon trades while retaining native individual-record evidence."""

    return _extract_polygon_trade_ticks_from_payload(_decode_payload(raw_message))


def extract_alpaca_trade_ticks(raw_message: Any) -> List[dict[str, Any]]:
    """Parse one Alpaca trade update into strict `{p, s, t}` ticks."""

    return [
        normalize_trade_tick(
            {
                "p": _field_value(raw_message, "price", "p"),
                "s": _field_value(raw_message, "size", "s"),
                "t": _coerce_epoch_millis(
                    _field_value(raw_message, "timestamp", "t")
                ),
            }
        )
    ]


def create_trade_streamer_from_env(
    provider_name: Optional[str] = None,
    symbol: Optional[str] = None,
    environ: Optional[Mapping[str, str]] = None,
) -> BaseTradeStreamer:
    """Create an active provider adapter from runtime/env configuration."""

    env = _resolve_environ(environ)
    resolved_provider = _resolve_provider_name(provider_name, env)

    if resolved_provider not in PROVIDER_REGISTRY:
        raise DataStreamError(f"unsupported data provider: {resolved_provider}")

    provider_cls = PROVIDER_REGISTRY[resolved_provider]
    return provider_cls(symbol=symbol, environ=env)


def create_historical_client_from_env(
    provider_name: Optional[str] = None,
    environ: Optional[Mapping[str, str]] = None,
) -> HistoricalDataClient:
    """Create the tick-history adapter paired with the active live provider."""

    env = _resolve_environ(environ)
    resolved_provider = _resolve_provider_name(provider_name, env)
    history_client_cls = HISTORICAL_PROVIDER_REGISTRY.get(resolved_provider)
    if history_client_cls is None:
        raise DataStreamError(
            "historical tick data is not implemented for provider: "
            f"{resolved_provider}"
        )
    return history_client_cls(environ=env)


def _resolve_environ(environ: Optional[Mapping[str, str]]) -> Mapping[str, str]:
    return os.environ if environ is None else environ


def _resolve_provider_name(
    provider_name: Optional[str],
    environ: Mapping[str, str],
) -> str:
    return (
        _clean_value(provider_name)
        or _env_value(environ, PROVIDER_ENV_VAR)
        or DEFAULT_DATA_PROVIDER
    ).lower()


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


def _create_polygon_rest_session() -> Any:
    try:
        import aiohttp
    except ImportError as exc:
        raise DataStreamError(
            "The `aiohttp` package is required for Polygon historical data."
        ) from exc

    timeout = aiohttp.ClientTimeout(total=POLYGON_REST_TIMEOUT_SECONDS)
    return aiohttp.ClientSession(timeout=timeout)


def _validate_historical_request(
    target_count: int,
    end_timestamp_ms: int,
) -> None:
    if (
        not isinstance(target_count, int)
        or isinstance(target_count, bool)
        or target_count <= 0
    ):
        raise DataStreamError("target_count must be a positive integer.")
    if (
        not isinstance(end_timestamp_ms, int)
        or isinstance(end_timestamp_ms, bool)
        or end_timestamp_ms <= 0
    ):
        raise DataStreamError(
            "end_timestamp_ms must be a positive integer."
        )


def _polygon_history_results(
    payload: Mapping[str, Any],
) -> Sequence[Mapping[str, Any]]:
    results = payload.get("results", ())
    if results is None:
        return ()
    if (
        not isinstance(results, Sequence)
        or isinstance(results, (str, bytes))
        or not all(isinstance(result, Mapping) for result in results)
    ):
        raise DataStreamError(
            "Polygon historical trades results must be a sequence of mappings."
        )
    return results


def _polygon_next_cursor(payload: Mapping[str, Any]) -> Optional[str]:
    direct_cursor = _clean_value(payload.get("cursor"))
    if direct_cursor is not None:
        return direct_cursor

    next_url = _clean_value(payload.get("next_url"))
    if next_url is None:
        return None

    cursor_values = parse_qs(
        urlsplit(next_url).query,
        keep_blank_values=False,
    ).get("cursor")
    if not cursor_values or not _clean_value(cursor_values[0]):
        raise DataStreamError(
            "Polygon historical next_url did not contain a cursor."
        )
    return str(cursor_values[0])


def _normalize_polygon_historical_trade(
    trade: Mapping[str, Any],
) -> dict[str, Any]:
    try:
        sip_timestamp_ns = int(trade["sip_timestamp"])
        return normalize_trade_tick(
            {
                "p": trade["price"],
                "s": trade["size"],
                "t": sip_timestamp_ns // 1_000_000,
                PROVIDER_EVIDENCE_KEY: {
                    "provider": MASSIVE_POLYGON_PROVIDER_ID,
                    "source": "historical",
                    "record": trade,
                },
            }
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise DataStreamError(
            f"Polygon historical trade has an invalid schema: {exc}"
        ) from exc


def _decode_payload(raw_message: Any) -> Any:
    if isinstance(raw_message, bytes):
        raw_message = raw_message.decode("utf-8")
    if isinstance(raw_message, str):
        return json.loads(raw_message)
    return raw_message


def _field_value(source: Any, *names: str) -> Any:
    if isinstance(source, Mapping):
        for name in names:
            if name in source:
                return source[name]
    else:
        for name in names:
            if hasattr(source, name):
                return getattr(source, name)

    raise DataStreamError(
        "Alpaca trade event missing required field: " + "/".join(names)
    )


def _coerce_epoch_millis(timestamp_value: Any) -> int:
    if isinstance(timestamp_value, datetime):
        timestamp = timestamp_value
    elif isinstance(timestamp_value, (int, float)):
        numeric_timestamp = float(timestamp_value)
        if numeric_timestamp > 1_000_000_000_000_000:
            return int(numeric_timestamp / 1_000_000)
        if numeric_timestamp > 1_000_000_000_000:
            return int(numeric_timestamp)
        return int(numeric_timestamp * 1000)
    elif isinstance(timestamp_value, str):
        timestamp = _parse_datetime_string(timestamp_value)
    else:
        raise DataStreamError(
            f"unsupported Alpaca timestamp type: {type(timestamp_value).__name__}"
        )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    return int(timestamp.timestamp() * 1000)


def _parse_datetime_string(timestamp_value: str) -> datetime:
    cleaned = timestamp_value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"

    if "." in cleaned:
        prefix, suffix = cleaned.split(".", 1)
        timezone_separator = "+" if "+" in suffix else "-" if "-" in suffix else None
        if timezone_separator is not None:
            fractional, timezone_part = suffix.split(timezone_separator, 1)
            cleaned = (
                prefix
                + "."
                + fractional[:6].ljust(6, "0")
                + timezone_separator
                + timezone_part
            )
        else:
            cleaned = prefix + "." + suffix[:6].ljust(6, "0")

    return datetime.fromisoformat(cleaned)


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
                            PROVIDER_EVIDENCE_KEY: {
                                "provider": MASSIVE_POLYGON_PROVIDER_ID,
                                "source": "live",
                                "record": message,
                            },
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
    "alpaca": AlpacaTradeStreamer,
    "polygon": PolygonTradeStreamer,
}

HISTORICAL_PROVIDER_REGISTRY = {
    "polygon": PolygonHistoryClient,
}


__all__ = [
    "ALPACA_API_KEY_ENV_VAR",
    "ALPACA_SECRET_KEY_ENV_VAR",
    "DEFAULT_DATA_PROVIDER",
    "DEFAULT_TARGET_SYMBOL",
    "HISTORICAL_PROVIDER_REGISTRY",
    "MASSIVE_POLYGON_PROVIDER_ID",
    "POLYGON_API_KEY_ENV_VAR",
    "POLYGON_EVENT_PREFIX",
    "POLYGON_REST_API_URL",
    "POLYGON_REST_MAX_PAGE_SIZE",
    "POLYGON_STOCKS_WS_URL",
    "POLYGON_WS_URL_ENV_VAR",
    "PROVIDER_ENV_VAR",
    "PROVIDER_REGISTRY",
    "TARGET_SYMBOL_ENV_VAR",
    "AlpacaTradeStreamer",
    "PolygonHistoryClient",
    "PolygonTradeStreamer",
    "authenticate_and_subscribe_polygon",
    "create_historical_client_from_env",
    "create_trade_streamer_from_env",
    "extract_alpaca_trade_ticks",
    "extract_polygon_trade_ticks",
    "polygon_trade_channel",
]
