"""Provider-agnostic live data testing and visualization harness.

This script consolidates the old raw stream debugger and terminal stream
viewer into one flexible utility. It is intentionally kept outside the core
engine path: developers can use it to inspect websocket connectivity, preview
standardized ticks moving through `TickDeque`, or simulate live market activity
without touching the production ingestion modules.

The harness is designed for change. Provider-specific wire protocols are kept
behind small mode runners, while the clean preview mode uses the public
`data_providers.py` and `data_stream.py` interfaces. Future providers, terminal
views, hotkey routers, or processor integrations can be added by replacing the
runner functions or dependency factories without changing the console display
contract.

Usage examples:

    python tools/harness.py
    python tools/harness.py --mode clean --symbol QQQ
    python tools/harness.py --mode clean --db-path data/live_alpha.db
    python tools/harness.py --mode raw --symbol SPY --provider polygon
    python tools/harness.py --mode raw --symbol SPY --provider alpaca
    python tools/harness.py --mode simulate --symbol QQQ
    python tools/harness.py --mode simulate --symbol QQQ --fuzz
    python tools/harness.py --mode simulate --simulate-stall
    python tools/harness.py --mode stress_test --symbol QQQ --fuzz
    python tools/harness.py --mode switch --provider polygon

Modes:

    raw
        Connect directly to the provider websocket and print unparsed raw text
        records to the console.

    clean
        Start the live provider queue, rehydrate the mathematical pipeline from
        tick history, remove overlap, and render standardized `{p, s, t}` ticks.

    simulate
        Bypass the network layer and inject realistic synthetic ticks directly
        into `TickDeque` to exercise the display path offline. Add `--fuzz` to
        independently inject malformed prices, sizes, and timestamps.

    stress_test
        Feed synthetic ticks directly through the Information-Space processor,
        transformer, and matrix builder without queue or terminal rendering.

    switch
        Explicit async placeholder for future multi-provider hotkey routing and
        runtime provider swapping.
"""

from __future__ import annotations

import argparse
import asyncio
from collections import deque
from contextlib import suppress
from copy import deepcopy
from dataclasses import dataclass
import inspect
import json
import logging
import os
from pathlib import Path
import random
import sys
from threading import RLock
import time
from types import TracebackType
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Optional,
    Sequence,
    Union,
)

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_providers import (  # noqa: E402
    DEFAULT_DATA_PROVIDER,
    DEFAULT_TARGET_SYMBOL,
    PROVIDER_ENV_VAR,
    PROVIDER_REGISTRY,
    TARGET_SYMBOL_ENV_VAR,
    create_historical_client_from_env,
    create_trade_streamer_from_env,
)
from data_stream import (  # noqa: E402
    BaseTradeStreamer,
    DataStreamError,
    HistoricalDataClient,
    Processor,
    TickDeque,
    TickProcessor,
    ingest_trade_stream,
)
from data_processors import DynamicVolumeProcessor  # noqa: E402
from data_transformers import RollingStatisticalTransformer  # noqa: E402
from core_shared.config import X_NUM_SAMPLES, Y_FORWARD_WINDOW  # noqa: E402
from core_shared.database_adapter import (  # noqa: E402
    AlphaManifestRepository,
    SQLiteManifestAdapter,
)
from core_shared.system_logger import (  # noqa: E402
    DEFAULT_SYSTEM_LOG_FILE,
    configure_system_logging,
    get_system_logger,
)
from engine_research.matrix_builder import MatrixBuilder  # noqa: E402
from engine_research.pattern_miner import FixedHorizonCalculator  # noqa: E402
from engine_research.walk_forward_validator import (  # noqa: E402
    evaluate_forward_performance,
    split_walk_forward,
    train_alpha_manifest,
)
from core_shared.watchdog import SystemWatchdog  # noqa: E402


logger = get_system_logger(__name__)

DEFAULT_PROVIDER = DEFAULT_DATA_PROVIDER
DEFAULT_SYMBOL = DEFAULT_TARGET_SYMBOL
DEFAULT_SIMULATION_PRICE = 350.0
SIMULATION_MIN_DELAY_SECONDS = 0.02
SIMULATION_MAX_DELAY_SECONDS = 0.05
FUZZ_MUTATION_PROBABILITY = 0.05
FUZZ_FLASH_CRASH_MIN_MULTIPLIER = 0.20
FUZZ_FLASH_CRASH_MAX_MULTIPLIER = 0.80
FUZZ_NEGATIVE_SIZE_MAX = 1_000
FUZZ_TIME_WARP_MIN_SECONDS = 5
FUZZ_TIME_WARP_MAX_SECONDS = 60
CLEAN_CONNECTION_INIT_WINDOW_SECONDS = 2.0
WATCHDOG_CHECK_INTERVAL_SECONDS = 0.5
WATCHDOG_STALE_AFTER_SECONDS = 1.0
SIMULATED_STALL_AFTER_TICKS = 3_000
SIMULATED_STALL_DURATION_SECONDS = 3.0
# REST transport granularity only. Mathematical readiness terminates hydration.
WARM_BOOT_FETCH_INCREMENT = 5_000
HEARTBEAT_INTERVAL_BARS = 1_000
DEFAULT_DB_PATH = "data/live_alpha.db"
DB_WRITE_QUEUE_MAXSIZE = 2
LIVE_TELEMETRY_LOG_PATH = DEFAULT_SYSTEM_LOG_FILE
SIMULATION_TELEMETRY_LOG_PATH = "data/sim_telemetry.log"
ASYNCIO_TEARDOWN_FILES = ("asyncio/sslproto.py", "asyncio/proactor_events.py")


BarConsumer = Callable[[dict[str, Any]], Union[Awaitable[None], None]]
AlphaSnapshotEvaluator = Callable[
    [Sequence[Mapping[str, object]], Sequence[Mapping[str, object]]],
    pd.DataFrame,
]
ManifestWrite = tuple[str, pd.DataFrame]


def _normalize_asset(asset: str) -> str:
    normalized_asset = str(asset).strip().upper()
    if not normalized_asset:
        raise DataStreamError("asset must not be empty.")
    return normalized_asset


def telemetry_log_path_for_mode(mode: str) -> str:
    """Return the isolated telemetry destination for one harness mode."""

    normalized_mode = str(mode).strip().lower()
    if normalized_mode in {"simulate", "stress_test"}:
        return SIMULATION_TELEMETRY_LOG_PATH
    return LIVE_TELEMETRY_LOG_PATH


def _configure_mode_telemetry(mode: str) -> None:
    configure_system_logging(telemetry_log_path_for_mode(mode))


class EvaluationHeartbeat:
    """Count completed live bars and schedule isolated alpha evaluations."""

    def __init__(
        self,
        downstream: BarConsumer,
        matrix_builder: MatrixBuilder,
        evaluator: AlphaSnapshotEvaluator,
        interval_bars: int = HEARTBEAT_INTERVAL_BARS,
        max_bars: Optional[int] = None,
        system_logger: Optional[logging.Logger] = None,
        asset: Optional[str] = None,
        manifest_repository: Optional[AlphaManifestRepository] = None,
    ) -> None:
        if not callable(downstream):
            raise DataStreamError("downstream must be a callable bar consumer.")
        if not callable(evaluator):
            raise DataStreamError("evaluator must be callable.")
        if (
            not isinstance(interval_bars, int)
            or isinstance(interval_bars, bool)
            or interval_bars <= 0
        ):
            raise DataStreamError("interval_bars must be a positive integer.")

        bar_capacity = matrix_builder.max_rows if max_bars is None else max_bars
        if (
            not isinstance(bar_capacity, int)
            or isinstance(bar_capacity, bool)
            or bar_capacity <= 0
        ):
            raise DataStreamError("max_bars must be a positive integer.")
        if (asset is None) != (manifest_repository is None):
            raise DataStreamError(
                "asset and manifest_repository must be configured together."
            )
        if manifest_repository is not None and not isinstance(
            manifest_repository,
            AlphaManifestRepository,
        ):
            raise DataStreamError(
                "manifest_repository must implement AlphaManifestRepository."
            )

        self.downstream = downstream
        self.matrix_builder = matrix_builder
        self.evaluator = evaluator
        self.interval_bars = interval_bars
        self.max_bars = bar_capacity
        self.logger = system_logger or logger
        self.asset = _normalize_asset(asset) if asset is not None else None
        self.manifest_repository = manifest_repository
        self._bars: deque[dict[str, Any]] = deque(maxlen=bar_capacity)
        self._bars_lock = RLock()
        self._enabled = False
        self._completed_bar_count = 0
        self._evaluation_count = 0
        self._evaluation_tasks: set[asyncio.Task[pd.DataFrame]] = set()
        self._last_manifest: Optional[pd.DataFrame] = None
        self._db_queue: asyncio.Queue[ManifestWrite] = asyncio.Queue(
            maxsize=DB_WRITE_QUEUE_MAXSIZE
        )
        self._db_worker_task: Optional[asyncio.Task[None]] = None

    @property
    def completed_bar_count(self) -> int:
        return self._completed_bar_count

    @property
    def evaluation_count(self) -> int:
        return self._evaluation_count

    @property
    def last_manifest(self) -> Optional[pd.DataFrame]:
        if self._last_manifest is None:
            return None
        return self._last_manifest.copy(deep=True)

    def enable(self, reset_count: bool = True) -> None:
        """Enable live-bar counting without discarding rehydrated memory."""

        self._start_db_worker()
        if reset_count:
            self._completed_bar_count = 0
        self._enabled = True

    def disable(self) -> None:
        self._enabled = False

    async def process_bar(self, bar: dict[str, Any]) -> None:
        """Synchronously forward, retain, count, and trigger one completed bar."""

        result = self.downstream(bar)
        if inspect.isawaitable(result):
            await result

        with self._bars_lock:
            self._bars.append(deepcopy(bar))

        if not self._enabled:
            return

        self._completed_bar_count += 1
        if self._completed_bar_count % self.interval_bars != 0:
            return

        bars_snapshot = self.snapshot_bars()
        matrix_snapshot = self.matrix_builder.snapshot()
        self._evaluation_count += 1
        task = asyncio.create_task(
            self._evaluate_snapshot(bars_snapshot, matrix_snapshot),
            name=f"alpha-evaluation-{self._evaluation_count}",
        )
        self._evaluation_tasks.add(task)
        task.add_done_callback(self._evaluation_tasks.discard)

    def snapshot_bars(self) -> list[dict[str, Any]]:
        """Return a thread-safe deep copy of the retained bar window."""

        with self._bars_lock:
            return deepcopy(list(self._bars))

    async def wait_for_idle(self) -> None:
        """Await every evaluation already scheduled by this heartbeat."""

        while self._evaluation_tasks:
            await asyncio.gather(*tuple(self._evaluation_tasks))

    async def shutdown(self) -> None:
        self.disable()
        await self.wait_for_idle()
        await self._db_queue.join()
        await self._stop_db_worker()

    async def _evaluate_snapshot(
        self,
        bars_snapshot: list[dict[str, Any]],
        matrix_snapshot: list[dict[str, Any]],
    ) -> pd.DataFrame:
        try:
            manifest = await asyncio.to_thread(
                self.evaluator,
                bars_snapshot,
                matrix_snapshot,
            )
            if not isinstance(manifest, pd.DataFrame):
                raise DataStreamError(
                    "alpha evaluator must return a pandas DataFrame."
                )
            self._last_manifest = manifest.copy(deep=True)
            self.logger.info(
                "Alpha heartbeat completed | bars=%d | matrix_rows=%d | "
                "manifest_shape=%s",
                len(bars_snapshot),
                len(matrix_snapshot),
                manifest.shape,
            )
            if (
                not manifest.empty
                and self.manifest_repository is not None
                and self.asset is not None
            ):
                await self._db_queue.put(
                    (self.asset, manifest.copy(deep=True))
                )
            return manifest
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.exception("Alpha heartbeat evaluation failed.")
            return pd.DataFrame()

    def _start_db_worker(self) -> None:
        if self.manifest_repository is None:
            return
        if self._db_worker_task is not None and not self._db_worker_task.done():
            return

        try:
            event_loop = asyncio.get_running_loop()
        except RuntimeError as exc:
            raise DataStreamError(
                "database writer requires an active asyncio event loop."
            ) from exc

        self._db_worker_task = event_loop.create_task(
            self._run_db_writer(),
            name=f"alpha-manifest-writer-{self.asset}",
        )

    async def _stop_db_worker(self) -> None:
        worker_task = self._db_worker_task
        if worker_task is None:
            return

        if not worker_task.done():
            worker_task.cancel()
        with suppress(asyncio.CancelledError):
            await worker_task
        self._db_worker_task = None

    async def _run_db_writer(self) -> None:
        if self.manifest_repository is None:
            return

        while True:
            asset, manifest = await self._db_queue.get()
            try:
                await asyncio.to_thread(
                    self.manifest_repository.upsert_manifest,
                    asset,
                    manifest,
                )
                self.logger.info(
                    "Alpha manifest persisted | asset=%s | patterns=%d",
                    asset,
                    len(manifest),
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger.exception(
                    "Alpha manifest persistence failed | asset=%s",
                    asset,
                )
            finally:
                self._db_queue.task_done()


@dataclass(frozen=True)
class InformationPipeline:
    """Explicit tick-processing graph and its readiness-owning stages."""

    tick_processor: TickProcessor
    processors: tuple[Processor, ...]
    evaluation_heartbeat: Optional[EvaluationHeartbeat] = None

    def __post_init__(self) -> None:
        if not self.processors:
            raise DataStreamError(
                "InformationPipeline requires readiness processors."
            )

    @property
    def is_ready(self) -> bool:
        return all(processor.is_ready for processor in self.processors)

    async def process_tick(self, tick: dict[str, Any]) -> None:
        await self.tick_processor.process_tick(tick)

    def enable_live_evaluations(self) -> None:
        if self.evaluation_heartbeat is not None:
            self.evaluation_heartbeat.enable(reset_count=True)

    async def shutdown_evaluations(self) -> None:
        if self.evaluation_heartbeat is not None:
            await self.evaluation_heartbeat.shutdown()


@dataclass(frozen=True)
class WarmBootResult:
    """Completed historical hydration and live-overlap filter result."""

    pipeline: InformationPipeline
    historical_tick_count: int
    final_historical_timestamp_ms: int
    discarded_live_overlap_count: int


def load_project_env(project_root: Path = PROJECT_ROOT) -> Optional[Path]:
    """Load `PROJECT_ROOT/.env` into `os.environ` without third-party packages."""

    env_path = project_root / ".env"
    if not env_path.exists():
        return None

    with env_path.open("r", encoding="utf-8") as env_file:
        for raw_line in env_file:
            parsed = _parse_env_line(raw_line)
            if parsed is None:
                continue
            key, value = parsed
            os.environ[key] = value

    return env_path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Market OS provider-agnostic live data utility.",
    )
    parser.add_argument(
        "--mode",
        choices=("raw", "clean", "simulate", "stress_test", "switch"),
        default="clean",
        help="Execution mode. Defaults to clean.",
    )
    parser.add_argument(
        "--symbol",
        default=DEFAULT_SYMBOL,
        help=f"Target ticker symbol. Defaults to {DEFAULT_SYMBOL}.",
    )
    parser.add_argument(
        "--provider",
        default=None,
        help=f"Market data provider. Defaults to {DEFAULT_PROVIDER}.",
    )
    parser.add_argument(
        "--db-path",
        default=DEFAULT_DB_PATH,
        help=f"Alpha manifest SQLite path. Defaults to {DEFAULT_DB_PATH}.",
    )
    parser.add_argument(
        "--fuzz",
        action="store_true",
        default=False,
        help="Inject independent Monte Carlo anomalies in simulation modes.",
    )
    parser.add_argument(
        "--simulate-stall",
        action="store_true",
        default=False,
        help="Pause simulated math processing to exercise Watchdog recovery.",
    )
    return parser


async def run_raw_mode(symbol: str, provider: str) -> None:
    _configure_mode_telemetry("raw")
    provider_name = provider.lower()
    provider_cls = PROVIDER_REGISTRY.get(provider_name)
    if provider_cls is None:
        raise DataStreamError(f"raw mode is not implemented for provider: {provider}")

    provider_instance = provider_cls(symbol=symbol)

    print("\nStarting raw websocket diagnostic stream.")
    print(f"Provider: {provider_name} | Symbol: {provider_instance.symbol}")
    print("Press Ctrl+C to exit cleanly.\n")

    packet_count = 0
    try:
        async for raw_payload in provider_instance.stream_raw_payloads():
            packet_count += 1
            print(f"[raw #{packet_count:,}] {_format_raw_record(raw_payload)}")
    finally:
        await provider_instance.disconnect()


async def run_clean_mode(
    symbol: str,
    provider: str,
    *,
    live_provider: Optional[BaseTradeStreamer] = None,
    historical_client: Optional[HistoricalDataClient] = None,
    pipeline_factory: Optional[Callable[[], InformationPipeline]] = None,
    manifest_repository: Optional[AlphaManifestRepository] = None,
    history_fetch_increment: int = WARM_BOOT_FETCH_INCREMENT,
    end_timestamp_ms: Optional[int] = None,
) -> None:
    _configure_mode_telemetry("clean")
    tick_queue = TickDeque()
    stop_event = asyncio.Event()
    provider_instance = (
        live_provider
        or create_trade_streamer_from_env(
            provider_name=provider,
            symbol=symbol,
        )
    )
    history_instance = (
        historical_client
        or create_historical_client_from_env(provider_name=provider)
    )
    ingest_task = asyncio.create_task(
        ingest_trade_stream(provider_instance, tick_queue, stop_event=stop_event)
    )
    watchdog: Optional[SystemWatchdog] = None
    watchdog_task: Optional[asyncio.Task[Any]] = None
    active_pipeline: Optional[InformationPipeline] = None

    print(f"Connecting to {provider} clean stream for {symbol}.")
    print("Press Ctrl+C to exit cleanly.\n")

    try:
        if not await _check_clean_connection_state(ingest_task):
            return

        # Anchor only after the live subscription is healthy. Everything at
        # or before this instant is covered by REST and filtered from the
        # already-buffering live queue, preventing both gaps and duplicates.
        historical_end_timestamp_ms = (
            int(time.time() * 1000)
            if end_timestamp_ms is None
            else end_timestamp_ms
        )
        active_pipeline_factory = pipeline_factory
        if active_pipeline_factory is None:
            active_pipeline_factory = lambda: _build_information_pipeline(
                asset=symbol if manifest_repository is not None else None,
                manifest_repository=manifest_repository,
            )
        warm_boot = await warm_boot_pipeline(
            historical_client=history_instance,
            symbol=symbol,
            live_tick_queue=tick_queue,
            end_timestamp_ms=historical_end_timestamp_ms,
            fetch_increment=history_fetch_increment,
            pipeline_factory=active_pipeline_factory,
        )
        active_pipeline = warm_boot.pipeline
        active_pipeline.enable_live_evaluations()
        processor = active_pipeline.tick_processor
        print(
            "Status: Warm Boot Ready | "
            f"history_ticks={warm_boot.historical_tick_count:,} | "
            "overlap_discarded="
            f"{warm_boot.discarded_live_overlap_count:,}"
        )
        watchdog = _build_pipeline_watchdog(provider_instance, processor)
        watchdog_task = asyncio.create_task(
            watchdog.start(check_interval=WATCHDOG_CHECK_INTERVAL_SECONDS),
            name="clean-pipeline-watchdog",
        )
        await _display_queue(
            tick_queue=tick_queue,
            source_label=f"{provider}:{symbol}",
            producer_task=ingest_task,
            processor=processor,
        )
    finally:
        if active_pipeline is not None:
            if active_pipeline.evaluation_heartbeat is not None:
                active_pipeline.evaluation_heartbeat.disable()
        await _stop_pipeline_watchdog(watchdog, watchdog_task)
        stop_event.set()
        await _cancel_tasks((ingest_task,))
        if active_pipeline is not None:
            await active_pipeline.shutdown_evaluations()
        tick_queue.close()
        print("\nClean stream shutdown complete.")


async def run_simulate_mode(
    symbol: str,
    provider: str,
    fuzz: bool = False,
    simulate_stall: bool = False,
    manifest_repository: Optional[AlphaManifestRepository] = None,
) -> None:
    _configure_mode_telemetry("simulate")
    del provider

    tick_queue = TickDeque()
    _attach_single_tick_append(tick_queue)
    stop_event = asyncio.Event()
    feed_pulse = _SimulationFeedPulse()
    pipeline = _build_information_pipeline(
        asset=symbol if manifest_repository is not None else None,
        manifest_repository=manifest_repository,
    )
    pipeline.enable_live_evaluations()
    processor = pipeline.tick_processor
    watchdog = _build_pipeline_watchdog(feed_pulse, processor)
    watchdog_task = asyncio.create_task(
        watchdog.start(check_interval=WATCHDOG_CHECK_INTERVAL_SECONDS),
        name="simulation-pipeline-watchdog",
    )
    simulator_task = asyncio.create_task(
        _inject_simulated_ticks(
            tick_queue=tick_queue,
            stop_event=stop_event,
            symbol=symbol,
            fuzz=fuzz,
            feed_pulse=feed_pulse,
            close_queue_on_exit=False,
        )
    )

    simulation_label = (
        "Monte Carlo fuzz simulation" if fuzz else "offline tick simulation"
    )
    print(f"Starting {simulation_label} for {symbol}.")
    print("Press Ctrl+C to exit cleanly.\n")

    try:
        await _display_queue(
            tick_queue=tick_queue,
            source_label="simulate",
            producer_task=simulator_task,
            processor=processor,
            simulate_stall=simulate_stall,
        )
    finally:
        if pipeline.evaluation_heartbeat is not None:
            pipeline.evaluation_heartbeat.disable()
        await _stop_pipeline_watchdog(watchdog, watchdog_task)
        stop_event.set()
        await _cancel_tasks((simulator_task,))
        await pipeline.shutdown_evaluations()
        tick_queue.close()
        print("\nSimulation shutdown complete.")


async def run_stress_test_mode(symbol: str, fuzz: bool) -> None:
    """Drive ticks through a direct pipeline without episodic research tasks."""

    _configure_mode_telemetry("stress_test")
    del symbol

    matrix_builder = MatrixBuilder(max_rows=10_000)
    transformer = RollingStatisticalTransformer(
        sink=matrix_builder.process_packet,
        lookback_scales=[2],
    )
    processor = DynamicVolumeProcessor(
        sink=transformer.process_bar,
        lookback_window=1,
        initial_volume_floor=10.0,
    )

    stop_event = asyncio.Event()
    count = 0
    try:
        async for tick in _synthetic_tick_generator(stop_event, fuzz=fuzz):
            await processor.process_tick(tick)
            count += 1
            if count % 1_000 == 0:
                print(
                    f"Processed {count} fuzzed ticks... "
                    f"Matrix rows: {len(matrix_builder)}",
                    end="\r",
                )
    finally:
        stop_event.set()


async def run_switch_mode(symbol: str, provider: str) -> None:
    """Placeholder for future runtime provider switching and hotkey routing."""

    _configure_mode_telemetry("switch")
    del symbol, provider
    print("Switch mode placeholder: runtime provider routing is not implemented yet.")


def _format_raw_record(raw_record: Any) -> str:
    if isinstance(raw_record, bytes):
        return raw_record.decode("utf-8", errors="replace")
    if isinstance(raw_record, str):
        return raw_record

    model_dump_json = getattr(raw_record, "model_dump_json", None)
    if callable(model_dump_json):
        return str(model_dump_json())

    try:
        return json.dumps(raw_record, default=str, sort_keys=True)
    except TypeError:
        return repr(raw_record)


async def _display_queue(
    tick_queue: TickDeque,
    source_label: str,
    producer_task: Optional[asyncio.Task[Any]] = None,
    processor: Optional[TickProcessor] = None,
    simulate_stall: bool = False,
) -> None:
    total_ticks_seen = 0
    last_tick_timestamp = 0
    processor_ticks_seen = 0
    stall_injected = False

    while True:
        if producer_task is not None and producer_task.done() and len(tick_queue) == 0:
            await _raise_task_failure(producer_task)
            break

        try:
            batch = await _pop_batch_with_timeout(
                tick_queue,
                max_items=256,
                timeout=0.25,
            )
        except asyncio.TimeoutError:
            continue

        if not batch:
            if tick_queue.closed:
                break
            continue

        total_ticks_seen += len(batch)
        if processor is not None:
            for tick in batch:
                await processor.process_tick(tick)
                processor_ticks_seen += 1
                if (
                    simulate_stall
                    and not stall_injected
                    and processor_ticks_seen >= SIMULATED_STALL_AFTER_TICKS
                ):
                    stall_injected = True
                    await asyncio.sleep(SIMULATED_STALL_DURATION_SECONDS)

        latest_tick = batch[-1]
        last_tick_timestamp = int(latest_tick["t"])
        output_line = (
            f"[{source_label}] "
            f"ticks={total_ticks_seen:<8,} "
            f"price={float(latest_tick['p']):<10.4f} "
            f"size={int(latest_tick['s']):<6,} "
            f"epoch_ms={last_tick_timestamp:<14} "
            f"queue={len(tick_queue):<5,}"
        )
        sys.stdout.write(f"\r{output_line}")
        sys.stdout.flush()


async def _pop_batch_with_timeout(
    tick_queue: TickDeque,
    max_items: int,
    timeout: float,
) -> list[dict[str, Any]]:
    pop_task = asyncio.create_task(tick_queue.pop_batch(max_items=max_items))
    try:
        completed, _ = await asyncio.wait((pop_task,), timeout=timeout)
        if not completed:
            raise asyncio.TimeoutError
        return pop_task.result()
    finally:
        if not pop_task.done():
            pop_task.cancel()
        with suppress(asyncio.CancelledError):
            await pop_task


async def _check_clean_connection_state(
    ingest_task: asyncio.Task[Any],
    init_window_seconds: float = CLEAN_CONNECTION_INIT_WINDOW_SECONDS,
) -> bool:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + init_window_seconds

    while loop.time() < deadline:
        if ingest_task.done():
            _consume_task_exception(ingest_task)
            print("Status: Connection Failed (Unauthorized or Network Error)")
            return False

        await asyncio.sleep(min(0.05, max(0.0, deadline - loop.time())))

    if ingest_task.done():
        _consume_task_exception(ingest_task)
        print("Status: Connection Failed (Unauthorized or Network Error)")
        return False

    print("Status: Connected / Streaming...")
    return True


async def _inject_simulated_ticks(
    tick_queue: TickDeque,
    stop_event: asyncio.Event,
    symbol: str,
    fuzz: bool = False,
    feed_pulse: Optional["_SimulationFeedPulse"] = None,
    close_queue_on_exit: bool = True,
) -> None:
    del symbol

    try:
        async for tick in _synthetic_tick_generator(
            stop_event=stop_event,
            fuzz=fuzz,
        ):
            if tick_queue.closed:
                break
            if feed_pulse is not None:
                feed_pulse.mark_network_read()
            tick_queue.append(tick)
            await asyncio.sleep(
                random.uniform(
                    SIMULATION_MIN_DELAY_SECONDS,
                    SIMULATION_MAX_DELAY_SECONDS,
                )
            )
    finally:
        if close_queue_on_exit:
            tick_queue.close()


async def _synthetic_tick_generator(
    stop_event: asyncio.Event,
    fuzz: bool = False,
) -> AsyncIterator[dict[str, Any]]:
    """Yield realistic ticks, optionally mutated by independent fuzz channels."""

    price = DEFAULT_SIMULATION_PRICE
    size_choices = (1, 5, 10, 25, 50, 100, 200, 500)
    size_weights = (20, 24, 22, 14, 9, 6, 3, 2)

    while not stop_event.is_set():
        price = max(0.01, price + random.gauss(0.0, 0.018))
        tick = {
            "p": round(price, 4),
            "s": int(random.choices(size_choices, weights=size_weights, k=1)[0]),
            "t": int(time.time() * 1000),
        }
        if fuzz:
            tick = _apply_fuzz_mutations(tick)

        yield tick


def _apply_fuzz_mutations(tick: dict[str, Any]) -> dict[str, Any]:
    """Apply independent Monte Carlo corruption channels to one tick copy."""

    mutated = dict(tick)

    if random.random() < FUZZ_MUTATION_PROBABILITY:
        if random.random() < 0.5:
            mutated["p"] = float("nan")
        else:
            mutated["p"] = float(mutated["p"]) * random.uniform(
                FUZZ_FLASH_CRASH_MIN_MULTIPLIER,
                FUZZ_FLASH_CRASH_MAX_MULTIPLIER,
            )

    if random.random() < FUZZ_MUTATION_PROBABILITY:
        if random.random() < 0.5:
            mutated["s"] = 0
        else:
            mutated["s"] = -random.randint(1, FUZZ_NEGATIVE_SIZE_MAX)

    if random.random() < FUZZ_MUTATION_PROBABILITY:
        warped_seconds = random.randint(
            FUZZ_TIME_WARP_MIN_SECONDS,
            FUZZ_TIME_WARP_MAX_SECONDS,
        )
        mutated["t"] = int(mutated["t"]) - (warped_seconds * 1_000)

    return mutated


def _attach_single_tick_append(tick_queue: TickDeque) -> None:
    if hasattr(tick_queue, "append"):
        return

    def append(tick: dict[str, Any]) -> int:
        return tick_queue.append_many((tick,))

    setattr(tick_queue, "append", append)


class _SimulationFeedPulse:
    """Expose synthetic feed activity through the live-provider pulse contract."""

    def __init__(self) -> None:
        self._last_network_read_time = time.monotonic()

    @property
    def last_network_read_time(self) -> float:
        return self._last_network_read_time

    def mark_network_read(self) -> None:
        self._last_network_read_time = time.monotonic()


def evaluate_alpha_snapshot(
    bars_snapshot: Sequence[Mapping[str, object]],
    matrix_snapshot: Sequence[Mapping[str, object]],
) -> pd.DataFrame:
    """Mine and validate one synchronized, immutable Information-Space window."""

    if len(bars_snapshot) != len(matrix_snapshot):
        raise DataStreamError(
            "alpha snapshots must contain the same number of bars and matrix rows."
        )
    if len(bars_snapshot) < 2:
        return pd.DataFrame()

    bars = [dict(bar) for bar in bars_snapshot]
    matrix_rows = [dict(row) for row in matrix_snapshot]
    for index, (bar, row) in enumerate(zip(bars, matrix_rows)):
        if "bar_id" not in bar or "bar_id" not in row:
            raise DataStreamError(
                "alpha snapshot records must include bar_id."
            )
        if int(bar["bar_id"]) != int(row["bar_id"]):
            raise DataStreamError(
                f"alpha snapshot bar_id mismatch at row {index}."
            )

    split = split_walk_forward(bars, matrix_rows)
    outcome_calculator = FixedHorizonCalculator(
        forward_window=Y_FORWARD_WINDOW
    )
    alpha_manifest = train_alpha_manifest(
        split.train_bars,
        split.train_matrix_rows,
        min_support=X_NUM_SAMPLES,
        outcome_calculator=outcome_calculator,
    )
    return evaluate_forward_performance(
        split.test_bars,
        split.test_matrix_rows,
        alpha_manifest,
        outcome_calculator=outcome_calculator,
    )


def _build_information_pipeline(
    heartbeat_interval_bars: int = HEARTBEAT_INTERVAL_BARS,
    alpha_evaluator: AlphaSnapshotEvaluator = evaluate_alpha_snapshot,
    asset: Optional[str] = None,
    manifest_repository: Optional[AlphaManifestRepository] = None,
) -> InformationPipeline:
    matrix_builder = MatrixBuilder()
    transformer = RollingStatisticalTransformer(
        sink=matrix_builder.process_packet,
        lookback_scales=[2],
    )
    evaluation_heartbeat = EvaluationHeartbeat(
        downstream=transformer.process_bar,
        matrix_builder=matrix_builder,
        evaluator=alpha_evaluator,
        interval_bars=heartbeat_interval_bars,
        asset=asset,
        manifest_repository=manifest_repository,
    )
    processor = DynamicVolumeProcessor(
        sink=evaluation_heartbeat.process_bar,
        lookback_window=1,
        initial_volume_floor=10.0,
    )
    return InformationPipeline(
        tick_processor=processor,
        processors=(processor, transformer),
        evaluation_heartbeat=evaluation_heartbeat,
    )


def _build_information_processor() -> DynamicVolumeProcessor:
    pipeline = _build_information_pipeline()
    processor = pipeline.tick_processor
    if not isinstance(processor, DynamicVolumeProcessor):
        raise DataStreamError(
            "default pipeline did not create DynamicVolumeProcessor."
        )
    return processor


async def warm_boot_pipeline(
    historical_client: HistoricalDataClient,
    symbol: str,
    live_tick_queue: TickDeque,
    end_timestamp_ms: int,
    fetch_increment: int = WARM_BOOT_FETCH_INCREMENT,
    pipeline_factory: Optional[Callable[[], InformationPipeline]] = None,
) -> WarmBootResult:
    """Hydrate a fresh pipeline until its explicit readiness contract passes."""

    if (
        not isinstance(fetch_increment, int)
        or isinstance(fetch_increment, bool)
        or fetch_increment <= 0
    ):
        raise DataStreamError("fetch_increment must be a positive integer.")
    if (
        not isinstance(end_timestamp_ms, int)
        or isinstance(end_timestamp_ms, bool)
        or end_timestamp_ms <= 0
    ):
        raise DataStreamError(
            "end_timestamp_ms must be a positive integer."
        )

    build_pipeline = pipeline_factory or _build_information_pipeline
    target_count = fetch_increment

    while True:
        historical_ticks = [
            dict(tick)
            async for tick in historical_client.fetch_historical_ticks(
                symbol=symbol,
                target_count=target_count,
                end_timestamp_ms=end_timestamp_ms,
            )
        ]
        if len(historical_ticks) != target_count:
            raise DataStreamError(
                "historical client returned "
                f"{len(historical_ticks)} of {target_count} requested ticks."
            )

        # Widen from the same anchor and rebuild. Applying a newly fetched
        # older chunk to an already-recent state would reverse causality.
        chronological_ticks = sorted(
            historical_ticks,
            key=lambda tick: int(tick["t"]),
        )
        candidate_pipeline = build_pipeline()
        for tick in chronological_ticks:
            await candidate_pipeline.process_tick(tick)

        if candidate_pipeline.is_ready:
            final_timestamp_ms = int(chronological_ticks[-1]["t"])
            discarded_count = live_tick_queue.discard_through(
                final_timestamp_ms
            )
            return WarmBootResult(
                pipeline=candidate_pipeline,
                historical_tick_count=len(chronological_ticks),
                final_historical_timestamp_ms=final_timestamp_ms,
                discarded_live_overlap_count=discarded_count,
            )

        target_count += fetch_increment


def _build_pipeline_watchdog(
    provider: Any,
    processor: TickProcessor,
) -> SystemWatchdog:
    return SystemWatchdog(
        {
            "network_feed": lambda: _pulse_health(
                provider.last_network_read_time,
                WATCHDOG_STALE_AFTER_SECONDS,
            ),
            "math_engine": lambda: _pulse_health(
                processor.last_processed_time,
                WATCHDOG_STALE_AFTER_SECONDS,
            ),
        }
    )


def _pulse_health(
    last_pulse_time: float,
    stale_after_seconds: float,
) -> tuple[bool, str]:
    pulse_age = max(0.0, time.monotonic() - float(last_pulse_time))
    is_healthy = pulse_age <= stale_after_seconds
    return is_healthy, f"stale for {pulse_age:.3f}s"


async def _stop_pipeline_watchdog(
    watchdog: Optional[SystemWatchdog],
    watchdog_task: Optional[asyncio.Task[Any]],
) -> None:
    if watchdog is None or watchdog_task is None:
        return

    watchdog.stop()
    if not watchdog_task.done():
        watchdog_task.cancel()
    with suppress(asyncio.CancelledError):
        await watchdog_task


async def _cancel_tasks(tasks: Iterable[asyncio.Task[Any]]) -> None:
    active_tasks = [task for task in tasks if not task.done()]
    for task in active_tasks:
        task.cancel()

    for task in active_tasks:
        with suppress(asyncio.CancelledError):
            await task


async def _raise_task_failure(task: asyncio.Task[Any]) -> None:
    with suppress(asyncio.CancelledError):
        exception = task.exception()
        if exception is not None:
            raise exception


def _consume_task_exception(task: asyncio.Task[Any]) -> Optional[BaseException]:
    with suppress(asyncio.CancelledError):
        return task.exception()
    return None


def _apply_cli_environment(symbol: str, provider: str) -> None:
    os.environ[TARGET_SYMBOL_ENV_VAR] = symbol.upper()
    os.environ[PROVIDER_ENV_VAR] = provider.lower()


def _parse_env_line(raw_line: str) -> Optional[tuple[str, str]]:
    stripped = raw_line.strip()
    if not stripped or stripped.startswith("#") or "=" not in stripped:
        return None

    if stripped.startswith("export "):
        stripped = stripped[len("export ") :].strip()

    key, value = stripped.split("=", 1)
    key = key.strip()
    value = value.strip()
    if not key:
        return None

    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        value = value[1:-1]

    return key, value


async def async_main(argv: Optional[list[str]] = None) -> None:
    _install_loop_exception_filter(asyncio.get_running_loop())
    load_project_env()
    args = build_parser().parse_args(argv)
    _configure_mode_telemetry(args.mode)
    provider = (args.provider or DEFAULT_PROVIDER).strip().lower()
    symbol = args.symbol.strip().upper()
    _apply_cli_environment(symbol=symbol, provider=provider)

    if args.mode in {"clean", "simulate"}:
        manifest_repository = SQLiteManifestAdapter(args.db_path)
        try:
            if args.mode == "simulate":
                await run_simulate_mode(
                    symbol,
                    provider,
                    fuzz=args.fuzz,
                    simulate_stall=args.simulate_stall,
                    manifest_repository=manifest_repository,
                )
            else:
                await run_clean_mode(
                    symbol,
                    provider,
                    manifest_repository=manifest_repository,
                )
        finally:
            await asyncio.to_thread(manifest_repository.close)
        return
    if args.mode == "stress_test":
        await run_stress_test_mode(symbol, fuzz=args.fuzz)
        return

    mode_runners: dict[str, Callable[[str, str], Awaitable[None]]] = {
        "raw": run_raw_mode,
        "switch": run_switch_mode,
    }
    await mode_runners[args.mode](symbol, provider)


def _install_loop_exception_filter(loop: asyncio.AbstractEventLoop) -> None:
    previous_handler = loop.get_exception_handler()

    def exception_handler(
        active_loop: asyncio.AbstractEventLoop,
        context: dict[str, Any],
    ) -> None:
        exception = context.get("exception")
        if isinstance(exception, (RuntimeError, AttributeError)):
            if _is_asyncio_ssl_proactor_teardown(exception, exception.__traceback__):
                return

        if previous_handler is not None:
            previous_handler(active_loop, context)
        else:
            active_loop.default_exception_handler(context)

    loop.set_exception_handler(exception_handler)


def _install_unraisablehook_filter() -> None:
    previous_hook = sys.unraisablehook

    def unraisablehook(unraisable: Any) -> None:
        exception = unraisable.exc_value
        traceback_obj = unraisable.exc_traceback
        source_object = getattr(unraisable, "object", None)
        if isinstance(exception, (RuntimeError, AttributeError)):
            if _is_asyncio_ssl_proactor_teardown(
                exception,
                traceback_obj,
                source_object,
            ):
                return

        previous_hook(unraisable)

    sys.unraisablehook = unraisablehook


def _is_asyncio_ssl_proactor_teardown(
    exception: BaseException,
    traceback_obj: Optional[TracebackType],
    source_object: Any = None,
) -> bool:
    if not isinstance(exception, (RuntimeError, AttributeError)):
        return False

    if _traceback_references_asyncio_teardown(traceback_obj):
        return True

    source_text = f"{source_object!r} {type(source_object)!r}"
    return (
        "_ProactorBasePipeTransport" in source_text
        or "_SSLProtocolTransport" in source_text
        or "asyncio.proactor_events" in source_text
        or "asyncio.sslproto" in source_text
    )


def _traceback_references_asyncio_teardown(
    traceback_obj: Optional[TracebackType],
) -> bool:
    while traceback_obj is not None:
        filename = traceback_obj.tb_frame.f_code.co_filename.replace("\\", "/")
        if any(filename.endswith(path) for path in ASYNCIO_TEARDOWN_FILES):
            return True
        traceback_obj = traceback_obj.tb_next
    return False


def main() -> None:
    _install_unraisablehook_filter()
    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        print("\nInterrupted by user. Live data harness shutdown complete.")
    except DataStreamError as exc:
        print(f"\nLive data harness error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
    except (RuntimeError, AttributeError) as exc:
        if _is_asyncio_ssl_proactor_teardown(exc, exc.__traceback__):
            print("\nLive data harness shutdown complete.")
            return
        raise


if __name__ == "__main__":
    main()
