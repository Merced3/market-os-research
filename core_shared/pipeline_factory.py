"""Shared construction and lifecycle management for Market OS pipelines.

This module owns the reusable experimental bar-processing graph, episodic
exploratory-candidate heartbeat, asynchronous manifest persistence, and
historical warm boot. CLI parsing, terminal rendering, provider diagnostics,
and execution mode loops remain outside this boundary. Public identifiers
containing ``alpha`` are legacy API/schema names, not research-validity claims.
"""

from __future__ import annotations

import asyncio
from collections import deque
from contextlib import suppress
from copy import deepcopy
from dataclasses import dataclass
import inspect
import logging
from threading import RLock
from typing import (
    Any,
    Awaitable,
    Callable,
    Mapping,
    Optional,
    Sequence,
    Union,
)

import pandas as pd

from core_shared.config import X_NUM_SAMPLES, Y_FORWARD_WINDOW
from core_shared.database_adapter import AlphaManifestRepository
from core_shared.system_logger import get_system_logger
from data_processors import DynamicVolumeProcessor
from data_stream import (
    DataStreamError,
    HistoricalDataClient,
    Processor,
    TickDeque,
    TickProcessor,
)
from data_transformers import RollingStatisticalTransformer
from engine_research.matrix_builder import MatrixBuilder
from engine_research.pattern_miner import FixedHorizonCalculator
from engine_research.walk_forward_validator import (
    evaluate_forward_performance,
    split_walk_forward,
    train_alpha_manifest,
)


logger = get_system_logger(__name__)

WARM_BOOT_FETCH_INCREMENT = 5_000
HEARTBEAT_INTERVAL_BARS = 1_000
DB_WRITE_QUEUE_MAXSIZE = 2

BarConsumer = Callable[[dict[str, Any]], Union[Awaitable[None], None]]
AlphaSnapshotEvaluator = Callable[
    [Sequence[Mapping[str, object]], Sequence[Mapping[str, object]]],
    pd.DataFrame,
]
ManifestWrite = tuple[str, pd.DataFrame]


class EvaluationHeartbeat:
    """Count completed live bars and schedule exploratory evaluations."""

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
                    "exploratory candidate evaluator must return a "
                    "pandas DataFrame."
                )
            self._last_manifest = manifest.copy(deep=True)
            self.logger.info(
                "Exploratory candidate heartbeat completed | bars=%d | "
                "matrix_rows=%d | manifest_shape=%s",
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
            self.logger.exception("Exploratory candidate evaluation failed.")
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
                    "Exploratory candidate manifest persisted | asset=%s | "
                    "patterns=%d",
                    asset,
                    len(manifest),
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger.exception(
                    "Exploratory candidate manifest persistence failed | asset=%s",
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


def evaluate_alpha_snapshot(
    bars_snapshot: Sequence[Mapping[str, object]],
    matrix_snapshot: Sequence[Mapping[str, object]],
) -> pd.DataFrame:
    """Mine and score one synchronized exploratory snapshot.

    The fixed split, fixed-horizon labels, and legacy variance gate implemented
    here are descriptive. They are not the Phase 5 validation protocol.
    """

    if len(bars_snapshot) != len(matrix_snapshot):
        raise DataStreamError(
            "candidate snapshots must contain the same number of bars and matrix rows."
        )
    if len(bars_snapshot) < 2:
        return pd.DataFrame()

    bars = [dict(bar) for bar in bars_snapshot]
    matrix_rows = [dict(row) for row in matrix_snapshot]
    for index, (bar, row) in enumerate(zip(bars, matrix_rows)):
        if "bar_id" not in bar or "bar_id" not in row:
            raise DataStreamError(
                "candidate snapshot records must include bar_id."
            )
        if int(bar["bar_id"]) != int(row["bar_id"]):
            raise DataStreamError(
                f"candidate snapshot bar_id mismatch at row {index}."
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


def build_information_pipeline(
    heartbeat_interval_bars: int = HEARTBEAT_INTERVAL_BARS,
    alpha_evaluator: AlphaSnapshotEvaluator = evaluate_alpha_snapshot,
    asset: Optional[str] = None,
    manifest_repository: Optional[AlphaManifestRepository] = None,
) -> InformationPipeline:
    """Construct the standard exploratory processing graph.

    Its current Information-Bar parameters are characterized by
    ``RISK-P0-005`` and are not a validated sampling contract.
    """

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


_build_information_pipeline = build_information_pipeline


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

    pipeline_builder = pipeline_factory or build_information_pipeline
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
        candidate_pipeline = pipeline_builder()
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


def _normalize_asset(asset: str) -> str:
    normalized_asset = str(asset).strip().upper()
    if not normalized_asset:
        raise DataStreamError("asset must not be empty.")
    return normalized_asset


__all__ = [
    "AlphaSnapshotEvaluator",
    "DB_WRITE_QUEUE_MAXSIZE",
    "EvaluationHeartbeat",
    "HEARTBEAT_INTERVAL_BARS",
    "InformationPipeline",
    "WARM_BOOT_FETCH_INCREMENT",
    "WarmBootResult",
    "build_information_pipeline",
    "evaluate_alpha_snapshot",
    "warm_boot_pipeline",
]
