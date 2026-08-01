"""Headless production entry point for the Market OS live engine.

The daemon uses the same provider-neutral queue, historical warm boot, and
Information-Space pipeline factory as the developer harness. Runtime status and
failures are written exclusively through centralized file telemetry.
"""

from __future__ import annotations

import argparse
import asyncio
from contextlib import suppress
from functools import partial
import time
from typing import Any, Optional, Sequence

from core_shared.database_adapter import SQLiteManifestAdapter
from core_shared.pipeline_factory import (
    EvaluationHeartbeat,
    InformationPipeline,
    WARM_BOOT_FETCH_INCREMENT,
    build_information_pipeline,
    warm_boot_pipeline,
)
from core_shared.system_logger import get_system_logger
from core_shared.watchdog import SystemWatchdog
from data_providers import (
    create_historical_client_from_env,
    create_trade_streamer_from_env,
)
from data_stream import (
    BaseTradeStreamer,
    DataStreamError,
    HistoricalDataClient,
    TickDeque,
    ingest_trade_stream,
    normalize_symbol,
)


DEFAULT_DB_PATH = "data/live_alpha.db"
PRODUCTION_DATA_PROVIDER = "alpaca" # polygon, alpaca, binance, coinbase, ftx, kraken, kucoin, okx... Whatever is built into the data_providers module and configured in the environment. This is the default provider for production use.
CONNECTION_INITIALIZATION_SECONDS = 2.0
QUEUE_BATCH_SIZE = 256
WATCHDOG_CHECK_INTERVAL_SECONDS = 0.5
WATCHDOG_STALE_AFTER_SECONDS = 1.0

logger = get_system_logger("main")


def build_parser() -> argparse.ArgumentParser:
    """Build the production daemon command-line interface."""

    parser = argparse.ArgumentParser(
        description="Run the headless Market OS live production engine."
    )
    parser.add_argument(
        "--symbol",
        required=True,
        help="Target asset symbol for the configured production provider.",
    )
    parser.add_argument(
        "--db-path",
        default=DEFAULT_DB_PATH,
        help=f"Alpha manifest SQLite path. Defaults to {DEFAULT_DB_PATH}.",
    )
    return parser


async def run_daemon(
    symbol: str,
    db_path: str = DEFAULT_DB_PATH,
) -> None:
    """Run the warm-booted live engine until cancellation or task failure."""

    normalized_symbol = normalize_symbol(symbol)
    db_adapter = SQLiteManifestAdapter(db_path)
    tick_queue = TickDeque()
    stop_event = asyncio.Event()

    live_provider: Optional[BaseTradeStreamer] = None
    ingest_task: Optional[asyncio.Task[Any]] = None
    consumer_task: Optional[asyncio.Task[int]] = None
    heartbeat: Optional[EvaluationHeartbeat] = None
    watchdog: Optional[SystemWatchdog] = None
    watchdog_task: Optional[asyncio.Task[None]] = None

    try:
        historical_client: HistoricalDataClient = (
            create_historical_client_from_env(
                provider_name=PRODUCTION_DATA_PROVIDER
            )
        )
        live_provider = create_trade_streamer_from_env(
            provider_name=PRODUCTION_DATA_PROVIDER,
            symbol=normalized_symbol,
        )

        ingest_task = asyncio.create_task(
            ingest_trade_stream(
                live_provider,
                tick_queue,
                stop_event=stop_event,
            ),
            name=f"live-ingestion-{normalized_symbol}",
        )
        await _verify_ingestion_startup(
            ingest_task,
            provider_name=PRODUCTION_DATA_PROVIDER,
        )

        historical_end_timestamp_ms = int(time.time() * 1_000)
        pipeline_factory = partial(
            build_information_pipeline,
            asset=normalized_symbol,
            manifest_repository=db_adapter,
        )
        warm_boot = await warm_boot_pipeline(
            historical_client=historical_client,
            symbol=normalized_symbol,
            live_tick_queue=tick_queue,
            end_timestamp_ms=historical_end_timestamp_ms,
            fetch_increment=WARM_BOOT_FETCH_INCREMENT,
            pipeline_factory=pipeline_factory,
        )
        pipeline = warm_boot.pipeline
        heartbeat = _require_evaluation_heartbeat(pipeline)
        heartbeat.enable()

        consumer_task = asyncio.create_task(
            _consume_live_ticks(tick_queue, pipeline),
            name=f"information-pipeline-{normalized_symbol}",
        )
        provider_for_watchdog: BaseTradeStreamer = live_provider
        watchdog = SystemWatchdog(
            {
                "live_stream": lambda: _live_stream_health(
                    provider_name=PRODUCTION_DATA_PROVIDER,
                    live_provider=provider_for_watchdog,
                    tick_queue=tick_queue,
                )
            }
        )
        watchdog_task = asyncio.create_task(
            watchdog.start(
                check_interval=WATCHDOG_CHECK_INTERVAL_SECONDS
            ),
            name=f"system-watchdog-{normalized_symbol}",
        )
        logger.info(
            "Production daemon ready | provider=%s | asset=%s | "
            "history_ticks=%d | overlap_discarded=%d | db_path=%s",
            PRODUCTION_DATA_PROVIDER,
            normalized_symbol,
            warm_boot.historical_tick_count,
            warm_boot.discarded_live_overlap_count,
            db_path,
        )

        await _run_until_background_exit(
            ingest_task,
            consumer_task,
            watchdog_task,
        )
    except asyncio.CancelledError:
        logger.info(
            "Production daemon cancellation requested | asset=%s",
            normalized_symbol,
        )
    finally:
        await _shutdown_runtime(
            symbol=normalized_symbol,
            tick_queue=tick_queue,
            stop_event=stop_event,
            live_provider=live_provider,
            ingest_task=ingest_task,
            consumer_task=consumer_task,
            heartbeat=heartbeat,
            watchdog=watchdog,
            watchdog_task=watchdog_task,
            db_adapter=db_adapter,
        )


async def _consume_live_ticks(
    tick_queue: TickDeque,
    pipeline: InformationPipeline,
) -> int:
    """Drain standardized live ticks into the shared Information-Space graph."""

    processed_ticks = 0
    while True:
        batch = await tick_queue.pop_batch(max_items=QUEUE_BATCH_SIZE)
        if not batch:
            if tick_queue.closed:
                return processed_ticks
            continue

        for tick in batch:
            await pipeline.process_tick(tick)
            processed_ticks += 1


async def _verify_ingestion_startup(
    ingest_task: asyncio.Task[Any],
    provider_name: str,
    initialization_seconds: float = CONNECTION_INITIALIZATION_SECONDS,
) -> None:
    """Fail startup if the live connection terminates during its handshake."""

    try:
        await asyncio.wait_for(
            asyncio.shield(ingest_task),
            timeout=initialization_seconds,
        )
    except asyncio.TimeoutError:
        logger.info(
            "Live %s ingestion connected and buffering.",
            provider_name,
        )
        return

    raise DataStreamError(
        f"Live {provider_name} ingestion stopped during "
        "connection initialization."
    )


def _require_evaluation_heartbeat(
    pipeline: InformationPipeline,
) -> EvaluationHeartbeat:
    """Return the heartbeat constructed and wired by the shared factory."""

    heartbeat = pipeline.evaluation_heartbeat
    if not isinstance(heartbeat, EvaluationHeartbeat):
        raise DataStreamError(
            "Shared information pipeline did not create EvaluationHeartbeat."
        )
    return heartbeat


async def _run_until_background_exit(
    ingest_task: asyncio.Task[Any],
    consumer_task: asyncio.Task[int],
    watchdog_task: asyncio.Task[None],
) -> None:
    """Remain alive indefinitely unless a critical background task stops."""

    keepalive_task = asyncio.create_task(
        asyncio.Event().wait(),
        name="production-daemon-keepalive",
    )
    try:
        completed, _ = await asyncio.wait(
            (
                ingest_task,
                consumer_task,
                watchdog_task,
                keepalive_task,
            ),
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in completed:
            if task is keepalive_task:
                continue
            if task.cancelled():
                raise asyncio.CancelledError
            exception = task.exception()
            if exception is not None:
                raise exception
            raise DataStreamError(
                f"Critical background task stopped unexpectedly: "
                f"{task.get_name()}."
            )
    finally:
        if not keepalive_task.done():
            keepalive_task.cancel()
        with suppress(asyncio.CancelledError):
            await keepalive_task


async def _shutdown_runtime(
    *,
    symbol: str,
    tick_queue: TickDeque,
    stop_event: asyncio.Event,
    live_provider: Optional[BaseTradeStreamer],
    ingest_task: Optional[asyncio.Task[Any]],
    consumer_task: Optional[asyncio.Task[int]],
    heartbeat: Optional[EvaluationHeartbeat],
    watchdog: Optional[SystemWatchdog],
    watchdog_task: Optional[asyncio.Task[None]],
    db_adapter: SQLiteManifestAdapter,
) -> None:
    """Release every asynchronous and persistent runtime resource."""

    logger.info("Production daemon shutdown started | asset=%s", symbol)
    if heartbeat is not None:
        heartbeat.disable()

    await _stop_watchdog(watchdog, watchdog_task)
    stop_event.set()
    tick_queue.close()
    await _cancel_task(ingest_task)
    await _cancel_task(consumer_task)

    if heartbeat is not None:
        try:
            await heartbeat.shutdown()
        except Exception:
            logger.exception(
                "Evaluation heartbeat shutdown failed | asset=%s",
                symbol,
            )

    if live_provider is not None:
        try:
            await live_provider.disconnect()
        except Exception:
            logger.exception(
                "Live provider disconnect failed | asset=%s",
                symbol,
            )

    try:
        db_adapter.close()
    except Exception:
        logger.exception(
            "Manifest database close failed | asset=%s",
            symbol,
        )

    logger.info("Production daemon shutdown complete | asset=%s", symbol)


def _live_stream_health(
    *,
    provider_name: str,
    live_provider: BaseTradeStreamer,
    tick_queue: TickDeque,
) -> tuple[bool, str]:
    pulse_age = max(
        0.0,
        time.monotonic() - float(live_provider.last_network_read_time),
    )
    is_healthy = (
        not tick_queue.closed
        and pulse_age <= WATCHDOG_STALE_AFTER_SECONDS
    )
    return (
        is_healthy,
        f"provider={provider_name} stale_for={pulse_age:.3f}s "
        f"queue_depth={len(tick_queue)}",
    )


async def _stop_watchdog(
    watchdog: Optional[SystemWatchdog],
    watchdog_task: Optional[asyncio.Task[None]],
) -> None:
    if watchdog is not None:
        watchdog.stop()
    if watchdog_task is None:
        return
    if not watchdog_task.done():
        watchdog_task.cancel()
    try:
        await watchdog_task
    except asyncio.CancelledError:
        return
    except Exception:
        logger.exception("System watchdog failed during shutdown.")


async def _cancel_task(task: Optional[asyncio.Task[Any]]) -> None:
    if task is None:
        return
    if not task.done():
        task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        return
    except Exception:
        logger.exception(
            "Background task failed during shutdown | task=%s",
            task.get_name(),
        )


async def async_main(argv: Optional[Sequence[str]] = None) -> None:
    """Parse runtime configuration and start the production daemon."""

    args = build_parser().parse_args(argv)
    await run_daemon(symbol=args.symbol, db_path=args.db_path)


def main() -> None:
    """Run the daemon with silent, file-only failure reporting."""

    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        logger.info("Production daemon interrupted by operator.")
    except Exception:
        logger.exception("Production daemon terminated with a fatal error.")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
