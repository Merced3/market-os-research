"""Provider-agnostic asynchronous trade ingestion for Market OS.

This module owns only queueing, backpressure protection, reconnection, and
processor fan-out. Concrete vendor protocols live in `data_providers.py`.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
import asyncio
from copy import deepcopy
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
    Iterable,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Union,
)

from core_shared.config import LIVE_TICK_QUEUE_MAXSIZE


STANDARD_TICK_KEYS = frozenset(("p", "s", "t"))
PROVIDER_EVIDENCE_KEY = "provider_evidence"
_PROVIDER_EVIDENCE_KEYS = frozenset(("provider", "source", "record"))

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


class TickQueueClosedError(DataStreamError):
    """Raised when a producer attempts to write after queue shutdown."""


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
    backpressure_events: int = 0
    backpressure_wait_seconds: float = 0.0


class TickDeque:
    """Bounded FIFO live-tick queue with lossless asynchronous backpressure.

    The historical name is retained to avoid a broad API rename during the P1
    safety repair (reference `KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md` for 
    more information). Unlike mathematical rolling deques, this queue never 
    evicts an unprocessed tick to make room for a newer one.
    """

    def __init__(self, maxsize: int = LIVE_TICK_QUEUE_MAXSIZE) -> None:
        if (
            not isinstance(maxsize, int)
            or isinstance(maxsize, bool)
            or maxsize <= 0
        ):
            raise DataStreamError("maxsize must be a positive integer.")

        self._items: asyncio.Queue[dict[str, Any]] = asyncio.Queue(
            maxsize=maxsize
        )
        self._has_items = asyncio.Event()
        self._closed_event = asyncio.Event()
        self._closed = False
        self._discard_through_timestamp_ms: Optional[int] = None
        self.stats = StreamStats()

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def maxsize(self) -> int:
        return self._items.maxsize

    def __len__(self) -> int:
        return self._items.qsize()

    async def append(self, tick: Mapping[str, Any]) -> int:
        """Append one tick, awaiting capacity rather than dropping data."""

        return await self.append_many((tick,))

    async def append_many(self, ticks: Iterable[Mapping[str, Any]]) -> int:
        """Append normalized ticks with bounded FIFO backpressure."""

        normalized_ticks = [normalize_trade_tick(tick) for tick in ticks]
        accepted = 0
        for tick in normalized_ticks:
            if await self._enqueue_tick(tick):
                accepted += 1

        return accepted

    async def _enqueue_tick(self, tick: dict[str, Any]) -> bool:
        if self._closed:
            raise TickQueueClosedError("cannot append to a closed tick queue.")
        if self._is_discarded_overlap(tick):
            self.stats.overlap_ticks_discarded += 1
            return False

        try:
            self._items.put_nowait(tick)
        except asyncio.QueueFull:
            self.stats.backpressure_events += 1
            wait_started = monotonic()
            put_task = asyncio.create_task(self._items.put(tick))
            close_task = asyncio.create_task(self._closed_event.wait())
            inserted = False
            try:
                done, _ = await asyncio.wait(
                    (put_task, close_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if put_task in done:
                    await put_task
                    inserted = True
                else:
                    put_task.cancel()
                    await asyncio.gather(put_task, return_exceptions=True)
                    raise TickQueueClosedError(
                        "tick queue closed while producer awaited capacity."
                    )
            except asyncio.CancelledError:
                if put_task.done() and not put_task.cancelled():
                    exception = put_task.exception()
                    inserted = exception is None
                    if inserted:
                        self._record_accepted_tick()
                if not put_task.done():
                    put_task.cancel()
                raise
            finally:
                self.stats.backpressure_wait_seconds += (
                    monotonic() - wait_started
                )
                if not put_task.done():
                    put_task.cancel()
                if not close_task.done():
                    close_task.cancel()
                await asyncio.gather(
                    put_task,
                    close_task,
                    return_exceptions=True,
                )

            if not inserted:
                return False

        self._record_accepted_tick()
        return True

    def _record_accepted_tick(self) -> None:
        self.stats.accepted_ticks += 1
        self.stats.max_queue_depth = max(
            self.stats.max_queue_depth,
            len(self),
        )
        self._has_items.set()

    def _is_discarded_overlap(self, tick: Mapping[str, Any]) -> bool:
        watermark = self._discard_through_timestamp_ms
        return watermark is not None and int(tick["t"]) <= watermark

    async def pop_batch(self, max_items: int = 1024) -> List[dict[str, Any]]:
        """Wait for and pop up to `max_items` standardized ticks."""

        if max_items <= 0:
            raise DataStreamError("max_items must be positive.")

        while self._items.empty():
            if self._closed:
                return []
            self._has_items.clear()
            if not self._items.empty():
                self._has_items.set()
                continue
            await self._has_items.wait()

        batch: List[dict[str, Any]] = []
        while not self._items.empty() and len(batch) < max_items:
            try:
                tick = self._items.get_nowait()
            except asyncio.QueueEmpty:
                break
            self._items.task_done()
            if self._is_discarded_overlap(tick):
                self.stats.overlap_ticks_discarded += 1
                continue
            batch.append(tick)

        if not self._items.empty():
            self._has_items.set()
        else:
            self._has_items.clear()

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

        current_watermark = self._discard_through_timestamp_ms
        self._discard_through_timestamp_ms = (
            timestamp_ms
            if current_watermark is None
            else max(current_watermark, timestamp_ms)
        )

        queued_items: List[dict[str, Any]] = []
        while True:
            try:
                queued_items.append(self._items.get_nowait())
            except asyncio.QueueEmpty:
                break
            self._items.task_done()

        retained_items = [
            tick
            for tick in queued_items
            if not self._is_discarded_overlap(tick)
        ]
        discarded_count = len(queued_items) - len(retained_items)
        for tick in retained_items:
            self._items.put_nowait(tick)
        self.stats.overlap_ticks_discarded += discarded_count

        if not self._items.empty():
            self._has_items.set()
        else:
            self._has_items.clear()
        return discarded_count

    def close(self) -> None:
        self._closed = True
        self._closed_event.set()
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
        """Convert one provider message into normalized trade events."""

    def message_event_count(self, raw_message: Any) -> int:
        """Return provider-native event count for diagnostics."""

        return len(self.extract_trade_ticks(raw_message))


def normalize_symbol(symbol: str) -> str:
    normalized_symbol = str(symbol).strip().upper()
    if not normalized_symbol:
        raise DataStreamError("symbol must not be empty.")
    return normalized_symbol


def normalize_trade_tick(tick: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize compatibility fields and preserve isolated provider evidence.

    Plain compatibility ticks retain their historical exact ``{p, s, t}``
    shape. When an adapter supplies a provider-evidence envelope, its native
    individual-trade record is deep-copied so normalization and queue transport
    cannot irreversibly strip or alias that evidence.
    """

    missing = STANDARD_TICK_KEYS.difference(tick.keys())
    if missing:
        raise DataStreamError(
            "standardized tick is missing required keys: "
            + ", ".join(sorted(missing))
        )

    normalized_tick = {
        "p": float(tick["p"]),
        "s": int(tick["s"]),
        "t": int(tick["t"]),
    }

    if PROVIDER_EVIDENCE_KEY in tick:
        normalized_tick[PROVIDER_EVIDENCE_KEY] = _normalize_provider_evidence(
            tick[PROVIDER_EVIDENCE_KEY]
        )

    return normalized_tick


def _normalize_provider_evidence(evidence: Any) -> dict[str, Any]:
    if not isinstance(evidence, Mapping):
        raise DataStreamError("provider_evidence must be a mapping.")

    missing = _PROVIDER_EVIDENCE_KEYS.difference(evidence.keys())
    if missing:
        raise DataStreamError(
            "provider_evidence is missing required keys: "
            + ", ".join(sorted(missing))
        )

    provider = evidence["provider"]
    source = evidence["source"]
    record = evidence["record"]
    if not isinstance(provider, str) or not provider.strip():
        raise DataStreamError("provider_evidence provider must be non-empty.")
    if not isinstance(source, str) or not source.strip():
        raise DataStreamError("provider_evidence source must be non-empty.")
    if not isinstance(record, Mapping):
        raise DataStreamError("provider_evidence record must be a mapping.")

    return {
        "provider": provider,
        "source": source,
        "record": deepcopy(dict(record)),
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
                await tick_queue.append_many(ticks)
            except TickQueueClosedError:
                raise
            except (DataStreamError, TypeError, ValueError):
                tick_queue.stats.parse_errors += 1
                continue

            ignored = event_count - len(ticks)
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

    queue = tick_queue if tick_queue is not None else TickDeque()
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
    "PROVIDER_EVIDENCE_KEY",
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
    "TickQueueClosedError",
    "ingest_trade_stream",
    "load_trade_streamer",
    "normalize_symbol",
    "normalize_trade_tick",
    "process_queue_stub",
    "run_streamer_forever",
    "run_trade_stream_pipeline",
]
