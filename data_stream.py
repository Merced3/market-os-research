"""Provider-agnostic asynchronous trade ingestion for Market OS.

This module owns only queueing, backpressure protection, reconnection, and
processor fan-out. Concrete vendor protocols live in `data_providers.py`.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
import asyncio
from collections import deque
from dataclasses import dataclass
import importlib
import inspect
import logging
from time import monotonic
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Deque,
    Iterable,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Union,
)


STANDARD_TICK_KEYS = frozenset(("p", "s", "t"))

Tick = Mapping[str, Any]
TickBatch = Sequence[Tick]
BatchProcessor = Callable[[TickBatch], Union[Awaitable[Any], Any]]


class Processor(Protocol):
    """Lifecycle contract shared by stateful mathematical pipeline stages."""

    @property
    def is_ready(self) -> bool:
        """Return whether every rolling dependency owned by this stage is full."""

        ...


class TickProcessor(Processor, Protocol):
    """Readiness-aware processor capable of consuming standardized ticks."""

    @property
    def last_processed_time(self) -> float:
        """Return the monotonic timestamp of the latest successful tick."""

        ...

    async def process_tick(self, tick: Tick) -> None:
        """Consume one standardized trade tick."""

        ...


class DataStreamError(RuntimeError):
    """Raised when the provider-agnostic ingestion layer cannot proceed."""


class HistoricalDataClient(ABC):
    """Provider-neutral contract for backward tick-level rehydration."""

    @abstractmethod
    async def fetch_historical_ticks(
        self,
        symbol: str,
        target_count: int,
        end_timestamp_ms: int,
    ) -> AsyncIterator[Mapping[str, Any]]:
        """Yield standardized trades backward from a temporal anchor."""

        if False:
            yield {}


@dataclass
class StreamStats:
    """Operational counters for ingestion and queue digestion."""

    provider_messages: int = 0
    accepted_ticks: int = 0
    ignored_events: int = 0
    parse_errors: int = 0
    reconnects: int = 0
    processor_batches: int = 0
    processed_ticks: int = 0
    max_queue_depth: int = 0
    dropped_ticks: int = 0
    overlap_ticks_discarded: int = 0


class TickDeque:
    """High-speed async-friendly wrapper around `collections.deque`."""

    def __init__(self, maxlen: Optional[int] = None) -> None:
        self._items: Deque[dict[str, Any]] = deque(maxlen=maxlen)
        self._has_items = asyncio.Event()
        self._closed = False
        self.stats = StreamStats()

    @property
    def closed(self) -> bool:
        return self._closed

    def __len__(self) -> int:
        return len(self._items)

    def append_many(self, ticks: Iterable[Mapping[str, Any]]) -> int:
        """Append strict `{p, s, t}` ticks without downstream business logic."""

        normalized_ticks = [normalize_trade_tick(tick) for tick in ticks]
        accepted = 0
        for tick in normalized_ticks:
            if self._items.maxlen is not None and len(self._items) == self._items.maxlen:
                self.stats.dropped_ticks += 1
            self._items.append(tick)
            accepted += 1

        if accepted:
            self.stats.accepted_ticks += accepted
            self.stats.max_queue_depth = max(self.stats.max_queue_depth, len(self))
            self._has_items.set()

        return accepted

    async def pop_batch(self, max_items: int = 1024) -> List[dict[str, Any]]:
        """Wait for and pop up to `max_items` standardized ticks."""

        if max_items <= 0:
            raise DataStreamError("max_items must be positive.")

        while not self._items:
            if self._closed:
                return []
            self._has_items.clear()
            await self._has_items.wait()

        batch: List[dict[str, Any]] = []
        while self._items and len(batch) < max_items:
            batch.append(self._items.popleft())

        if self._items:
            self._has_items.set()

        return batch

    def discard_through(self, timestamp_ms: int) -> int:
        """Discard queued ticks at or before an inclusive overlap boundary."""

        if (
            not isinstance(timestamp_ms, int)
            or isinstance(timestamp_ms, bool)
            or timestamp_ms < 0
        ):
            raise DataStreamError(
                "timestamp_ms must be a non-negative integer."
            )

        retained_items: Deque[dict[str, Any]] = deque(
            (
                tick
                for tick in self._items
                if int(tick["t"]) > timestamp_ms
            ),
            maxlen=self._items.maxlen,
        )
        discarded_count = len(self._items) - len(retained_items)
        self._items = retained_items
        self.stats.overlap_ticks_discarded += discarded_count

        if self._items:
            self._has_items.set()
        else:
            self._has_items.clear()
        return discarded_count

    def close(self) -> None:
        self._closed = True
        self._has_items.set()


class BaseTradeStreamer(ABC):
    """Provider adapter interface for ticker-agnostic trade ingestion."""

    def __init__(
        self,
        symbol: str,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.symbol = normalize_symbol(symbol)
        self.logger = logger or logging.getLogger("market_os.data_stream")
        self._last_network_read_time = monotonic()

    @property
    def last_network_read_time(self) -> float:
        """Return the monotonic timestamp of the latest provider message read."""

        return self._last_network_read_time

    def _mark_network_read(self) -> None:
        self._last_network_read_time = monotonic()

    @abstractmethod
    async def connect(self) -> None:
        """Open the provider connection."""

    @abstractmethod
    async def authenticate(self) -> None:
        """Authenticate the open provider connection."""

    @abstractmethod
    async def subscribe(self, symbol: str) -> None:
        """Subscribe to the provider's trade stream for `symbol`."""

    @abstractmethod
    async def disconnect(self) -> None:
        """Close the provider connection."""

    @abstractmethod
    def raw_messages(self) -> AsyncIterator[Any]:
        """Yield provider-native raw messages."""

    @abstractmethod
    async def stream_raw_payloads(self) -> AsyncIterator[Any]:
        """Yield unmodified provider payloads for diagnostic consumers."""

        if False:
            yield None

    @abstractmethod
    def extract_trade_ticks(self, raw_message: Any) -> List[dict[str, Any]]:
        """Convert one provider message into strict `{p, s, t}` ticks."""

    def message_event_count(self, raw_message: Any) -> int:
        """Return provider-native event count for diagnostics."""

        return len(self.extract_trade_ticks(raw_message))


def normalize_symbol(symbol: str) -> str:
    normalized_symbol = str(symbol).strip().upper()
    if not normalized_symbol:
        raise DataStreamError("symbol must not be empty.")
    return normalized_symbol


def normalize_trade_tick(tick: Mapping[str, Any]) -> dict[str, Any]:
    """Return the strict downstream tick shape: price, size, timestamp-ms."""

    missing = STANDARD_TICK_KEYS.difference(tick.keys())
    if missing:
        raise DataStreamError(
            "standardized tick is missing required keys: "
            + ", ".join(sorted(missing))
        )

    return {
        "p": float(tick["p"]),
        "s": int(tick["s"]),
        "t": int(tick["t"]),
    }


def load_trade_streamer(import_path: str, **provider_kwargs: Any) -> BaseTradeStreamer:
    """Load a provider adapter dynamically from `module:ClassName`."""

    if ":" in import_path:
        module_name, class_name = import_path.split(":", 1)
    else:
        module_name, class_name = import_path.rsplit(".", 1)

    provider_cls = getattr(importlib.import_module(module_name), class_name)
    provider = provider_cls(**provider_kwargs)
    if not isinstance(provider, BaseTradeStreamer):
        raise DataStreamError(
            f"{import_path} did not create a BaseTradeStreamer instance."
        )
    return provider


async def ingest_trade_stream(
    provider: BaseTradeStreamer,
    tick_queue: TickDeque,
    stop_event: Optional[asyncio.Event] = None,
) -> StreamStats:
    """Run one provider-agnostic ingestion session."""

    await provider.connect()
    try:
        await provider.authenticate()
        await provider.subscribe(provider.symbol)

        async for raw_message in provider.raw_messages():
            provider._mark_network_read()
            if stop_event is not None and stop_event.is_set():
                break

            tick_queue.stats.provider_messages += 1
            try:
                ticks = provider.extract_trade_ticks(raw_message)
                event_count = provider.message_event_count(raw_message)
                accepted = tick_queue.append_many(ticks)
            except (DataStreamError, TypeError, ValueError):
                tick_queue.stats.parse_errors += 1
                continue

            ignored = event_count - accepted
            if ignored > 0:
                tick_queue.stats.ignored_events += ignored
    finally:
        await provider.disconnect()

    return tick_queue.stats


async def run_streamer_forever(
    provider: BaseTradeStreamer,
    tick_queue: TickDeque,
    stop_event: Optional[asyncio.Event] = None,
    initial_backoff_seconds: float = 1.0,
    max_backoff_seconds: float = 60.0,
) -> StreamStats:
    """Maintain continuous ingestion with exponential backoff reconnects."""

    delay = initial_backoff_seconds
    while stop_event is None or not stop_event.is_set():
        try:
            await ingest_trade_stream(provider, tick_queue, stop_event=stop_event)
            delay = initial_backoff_seconds
            if stop_event is not None and stop_event.is_set():
                break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            tick_queue.stats.reconnects += 1
            provider.logger.warning(
                "Trade stream disconnected: %s. Reconnecting in %.1fs.",
                exc,
                delay,
            )
            await _sleep_or_stop(delay, stop_event)
            delay = min(delay * 2.0, max_backoff_seconds)

    tick_queue.close()
    return tick_queue.stats


async def process_queue_stub(
    tick_queue: TickDeque,
    processors: Sequence[BatchProcessor],
    max_batch_size: int = 1024,
) -> int:
    """Consume standardized ticks and fan them out to injected processors."""

    if not processors:
        raise DataStreamError("process_queue_stub requires injected processors.")

    processed_ticks = 0
    while True:
        batch = await tick_queue.pop_batch(max_batch_size)
        if not batch:
            if tick_queue.closed:
                break
            continue

        await asyncio.gather(
            *(_call_processor(processor, batch) for processor in processors)
        )
        processed_ticks += len(batch)
        tick_queue.stats.processor_batches += 1
        tick_queue.stats.processed_ticks += len(batch)

    return processed_ticks


async def run_trade_stream_pipeline(
    provider: BaseTradeStreamer,
    processors: Sequence[BatchProcessor],
    tick_queue: Optional[TickDeque] = None,
    stop_event: Optional[asyncio.Event] = None,
) -> StreamStats:
    """Run provider ingestion and injected processors concurrently."""

    queue = tick_queue or TickDeque()
    consumer_task = asyncio.create_task(
        process_queue_stub(queue, processors=processors)
    )

    try:
        await run_streamer_forever(provider, queue, stop_event=stop_event)
    finally:
        queue.close()
        await consumer_task

    return queue.stats


async def _call_processor(
    processor: BatchProcessor,
    batch: TickBatch,
) -> Any:
    result = processor(batch)
    if inspect.isawaitable(result):
        return await result
    return result


async def _sleep_or_stop(
    delay_seconds: float,
    stop_event: Optional[asyncio.Event],
) -> None:
    if stop_event is None:
        await asyncio.sleep(delay_seconds)
        return

    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
    except asyncio.TimeoutError:
        return


__all__ = [
    "STANDARD_TICK_KEYS",
    "BaseTradeStreamer",
    "BatchProcessor",
    "DataStreamError",
    "HistoricalDataClient",
    "Processor",
    "StreamStats",
    "Tick",
    "TickBatch",
    "TickDeque",
    "TickProcessor",
    "ingest_trade_stream",
    "load_trade_streamer",
    "normalize_symbol",
    "normalize_trade_tick",
    "process_queue_stub",
    "run_streamer_forever",
    "run_trade_stream_pipeline",
]
