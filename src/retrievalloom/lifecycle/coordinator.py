"""Lifecycle coordination through refresh-engine: discovery, retries, scheduling, tasks."""

from __future__ import annotations

import asyncio
import contextlib
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from refresh_engine import (
    AsyncScheduler,
    DiscoveryResult,
    OverlapPolicy,
    RefreshConfig,
    RefreshEngine,
    RefreshEngineConfig,
    RefreshMode,
    RefreshOperation,
    RefreshRequest,
    Resource,
    ResourceSnapshot,
    ResourceSource,
    RetryConfig,
    SchedulerConfig,
    ShutdownOptions,
    TimeoutConfig,
)
from resourcera import WorkloadProfile, WorkloadRequirements

from retrievalloom.config import EngineLimits
from retrievalloom.domain.hashing import random_id
from retrievalloom.domain.inputs import Scope
from retrievalloom.domain.records import (
    CoverageState,
    ErrorInfo,
    LifecycleTask,
    TaskKind,
    TaskState,
)
from retrievalloom.domain.reports import LifecycleTaskRef, LifecycleTaskResult
from retrievalloom.errors import (
    BackendTimeoutError,
    BackendUnavailableError,
    ConfigurationError,
    LifecycleError,
    OperationTimeoutError,
    ResourceAdmissionError,
    VersionConflictError,
)
from retrievalloom.lifecycle.indexer import task_units
from retrievalloom.runtime.concurrency import AdaptiveLimiter
from retrievalloom.storage.refresh_state import MetadataStateStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from refresh_engine import RefreshOperationContext, RefreshResult

    from retrievalloom.config import LifecycleConfig
    from retrievalloom.domain.base import Clock
    from retrievalloom.lifecycle.indexer import UnitIndexer
    from retrievalloom.lifecycle.purge import DocumentEraser
    from retrievalloom.lifecycle.units import IndexUnit
    from retrievalloom.storage.base import DocumentMetadataStoreABC

RETRYABLE = (
    BackendUnavailableError,
    BackendTimeoutError,
    VersionConflictError,
    ResourceAdmissionError,
    OperationTimeoutError,
)
_TERMINAL = {TaskState.SUCCEEDED, TaskState.FAILED, TaskState.CANCELLED}
_STATE_NAMESPACE = "lifecycle"
_ROUND_SCOPE: ContextVar[Scope | None] = ContextVar("lifecycle_round_scope", default=None)
# Automatic lifecycle concurrency: index units mix CPU (tokenising, encoding) and I/O.
LIFECYCLE_FLOOR = 4
LIFECYCLE_REQUIREMENTS = WorkloadRequirements(cpu=0.5, memory="64MB", profile=WorkloadProfile.MIXED)  # type: ignore[arg-type]


def resource_id(scope: Scope, unit: IndexUnit) -> str:
    """refresh-engine resource id of a unit in a scope."""
    return f"{scope.key}:{unit.name}:{unit.instance or '-'}"


class _UnitSource(ResourceSource):
    """Discovers the (scope, unit) pairs that lag behind the metadata store."""

    def __init__(self, coordinator: LifecycleCoordinator) -> None:
        self._coordinator = coordinator

    async def discover(self) -> DiscoveryResult:
        return DiscoveryResult(self._coordinator.discover_targets(), complete=False)

    async def snapshot(self, resource: Resource, /) -> ResourceSnapshot:
        return ResourceSnapshot(
            resource.resource_id,
            metadata={"scope": resource.metadata["scope"], "unit": resource.metadata["unit"]},
        )


class _UnitOperation(RefreshOperation):
    """Runs the indexer for one discovered (scope, unit)."""

    def __init__(self, coordinator: LifecycleCoordinator) -> None:
        self._coordinator = coordinator

    async def __call__(self, context: RefreshOperationContext, /) -> None:
        await self._coordinator.process(context.resource)


class LifecycleCoordinator:
    """Drives index units to coverage with refresh-engine and manages lifecycle tasks."""

    def __init__(
        self,
        store: DocumentMetadataStoreABC,
        indexer: UnitIndexer,
        units: Sequence[IndexUnit],
        config: LifecycleConfig,
        *,
        instance_id: str,
        engine_id: str,
        clock: Clock,
        logger: Any,
        eraser: DocumentEraser | None = None,
        limiter: AdaptiveLimiter | None = None,
    ) -> None:
        self._store = store
        self._indexer = indexer
        self._units = tuple(units)
        self._config = config
        self._instance_id = instance_id
        self._engine_id = engine_id
        self._clock = clock
        self._logger = logger
        self._eraser = eraser
        self._limiter = limiter or AdaptiveLimiter.from_setting(
            "lifecycle",
            config.max_concurrency,
            floor=LIFECYCLE_FLOOR,
            ceiling=EngineLimits().max_lifecycle_concurrency,
            requirements=LIFECYCLE_REQUIREMENTS,
        )
        self._housekeeping_interval = timedelta(seconds=config.housekeeping_interval)
        self._started_at = clock()
        self._housekept_at = datetime.min.replace(tzinfo=UTC)
        self._retried_at = datetime.min.replace(tzinfo=UTC)
        self._scheduler: AsyncScheduler | None = None
        self._kicked: asyncio.Task[None] | None = None
        self._refresh = RefreshEngine(
            RefreshEngineConfig(
                source=_UnitSource(self),
                operation=_UnitOperation(self),
                store=MetadataStateStore(store, _STATE_NAMESPACE),
                config=RefreshConfig(
                    # A coalesced round could expose another caller's executions or warnings.
                    overlap_policy=OverlapPolicy.QUEUE,
                    # refresh-engine schedules up to the ceiling; the limiter admits units.
                    max_concurrency=self._limiter.maximum,
                    retry=RetryConfig(
                        max_attempts=config.max_attempts,
                        initial_delay=0.05,
                        max_delay=2.0,
                        retryable_exceptions=RETRYABLE,
                    ),
                    timeout=TimeoutConfig(),
                ),
            )
        )

    @property
    def units(self) -> tuple[IndexUnit, ...]:
        """Configured index units."""
        return self._units

    def unit(self, name: str) -> IndexUnit:
        """Configured unit called ``name`` (``<channel>.<method>``)."""
        for unit in self._units:
            if unit.name == name:
                return unit
        raise ConfigurationError("unknown or disabled index unit", details={"unit": name})

    # refresh-engine callbacks -----------------------------------------------------------
    async def discover_targets(self) -> AsyncIterator[Resource]:
        """Yield the lagging units within the current refresh's scope."""
        selected = _ROUND_SCOPE.get()
        async with self._store.transaction(selected, write=False) as transaction:
            if selected is None:
                scopes = await transaction.list_scopes()
            else:
                scope = await transaction.get_scope(selected.key)
                scopes = () if scope is None else (scope,)
        for scope in scopes:
            for unit in self._units:
                if await self._indexer.needs_work(scope, unit):
                    yield Resource(
                        resource_id(scope, unit),
                        metadata={
                            "scope": scope.key,
                            "scope_fields": scope.model_dump(),
                            "unit": unit.name,
                        },
                    )

    async def process(self, resource: Resource) -> None:
        """Index one discovered target."""
        scope = Scope.model_validate(resource.metadata["scope_fields"])
        unit = self.unit(resource.metadata["unit"])
        async with self._limiter.slot():
            try:
                # The deadline starts once a permit is held, so queueing never times out.
                async with asyncio.timeout(self._config.unit_timeout):
                    await self._indexer.run(scope, unit)
            except TimeoutError as exc:
                self._limiter.signal_overload("indexing timed out")
                raise OperationTimeoutError(
                    "index unit round timed out",
                    details={"unit": unit.name, "timeout": self._config.unit_timeout},
                ) from exc
            except (BackendTimeoutError, BackendUnavailableError, OperationTimeoutError) as exc:
                self._limiter.signal_overload(f"indexing raised {type(exc).__name__}")
                raise

    # rounds -----------------------------------------------------------------------------
    async def run_once(self, scope: Scope | None = None) -> RefreshResult:
        """Run one lifecycle round (all scopes, or only ``scope``).

        The round first evicts objects other engines purged from this engine's
        engine-local units; a failed eviction is logged and retried next round.
        """
        await self._evict_purged(scope)
        request = (
            RefreshRequest(mode=RefreshMode.FULL)
            if scope is None
            else RefreshRequest(
                mode=RefreshMode.TARGETED,
                resource_ids=frozenset(resource_id(scope, unit) for unit in self._units),
            )
        )
        token = _ROUND_SCOPE.set(scope)
        try:
            result = await self._refresh.refresh(request)
        finally:
            _ROUND_SCOPE.reset(token)
        await self._settle_tasks(scope, result)
        if result.errors:
            self._logger.warning(
                "lifecycle_round_errors",
                status=result.status.value,
                errors=[issue.message for issue in result.errors][:10],
            )
        return result

    async def maintain(self, scope: Scope | None = None, *, housekeeping: bool = True) -> None:
        """Reconcile and clean the selected scope; only global rounds manage instances."""
        now = self._clock()
        expired: list[str] = []
        async with self._store.transaction(scope, write=True) as transaction:
            if scope is None:
                await transaction.heartbeat_instance(
                    self._instance_id,
                    self._engine_id,
                    started_at=self._started_at,
                    expires_at=now + timedelta(seconds=self._config.instance_ttl),
                )
                expired = [
                    instance
                    for instance in await transaction.expired_instances(now=now)
                    if instance != self._instance_id
                ]
                scopes = await transaction.list_scopes()
                await transaction.purge_expired_leases(now=now)
            else:
                registered = await transaction.get_scope(scope.key)
                if registered is None:
                    return
                await transaction.purge_scoped_expired_leases(registered.key, now=now)
                scopes = (registered,)
        for selected in scopes:
            for unit in self._units:
                await self._indexer.reconcile(selected, unit)
        retry_after = self._config.retry_failed_after
        if retry_after is not None and (
            scope is not None or now - self._retried_at >= timedelta(seconds=retry_after / 2)
        ):
            await self._retry_failed(scopes, now, retry_after)
            if scope is None:
                self._retried_at = now
        for instance in expired:
            async with self._store.transaction(write=True) as transaction:
                await transaction.purge_instance(instance)
            self._logger.info("engine_instance_purged", instance_id=instance)
        if not housekeeping:
            return
        for selected in scopes:
            await self.housekeep(selected)
        if scope is None:
            self._housekept_at = now

    async def _retry_failed(self, scopes: Sequence[Scope], now: datetime, initial: float) -> None:
        """Queue failed coverage again whose retryable error has outlived its backoff.

        Coverage fails after ``max_attempts`` attempts; when the last error is retryable
        (a backend outage, a timeout) the row is set pending again once
        ``retry_failed_after * 2 ** (attempts - max_attempts)`` seconds (at most
        ``retry_failed_max_delay``) have passed since it failed. ``attempts`` is kept,
        so every further failure doubles the delay; a backfill resets it.
        Global maintenance throttles sweeps; scoped rounds independently check their
        own rows. The sweep is idempotent across engines sharing the store.
        """
        for scope in scopes:
            for unit in self._units:
                requeued = await self._requeue_failed(scope, unit, now, initial)
                if requeued:
                    self._logger.info(
                        "failed_coverage_requeued",
                        scope=scope.key,
                        unit=unit.name,
                        documents=requeued,
                    )

    async def _requeue_failed(
        self, scope: Scope, unit: IndexUnit, now: datetime, initial: float
    ) -> int:
        config = self._config
        key = unit.key(scope)
        requeued = 0
        cursor: str | None = None
        while True:
            async with self._store.transaction(scope, write=True) as transaction:
                rows = await transaction.list_coverage(
                    key,
                    (CoverageState.FAILED,),
                    limit=config.batch_size,
                    after_document_uid=cursor,
                )
                due = [
                    row
                    for row in rows
                    if row.last_error is not None
                    and row.last_error.retryable
                    and now - row.updated_at
                    >= timedelta(
                        seconds=min(
                            initial * 2 ** min(32, max(0, row.attempts - config.max_attempts)),
                            config.retry_failed_max_delay,
                        )
                    )
                ]
                await transaction.upsert_coverage(
                    [
                        row.model_copy(update={"state": CoverageState.PENDING, "updated_at": now})
                        for row in due
                    ]
                )
            requeued += len(due)
            if len(rows) < config.batch_size:
                return requeued
            cursor = rows[-1].document_uid

    async def housekeep(self, scope: Scope) -> None:
        """Purge expired tombstones; prune events, version history and purge log of ``scope``.

        Failures are logged and retried on the next maintenance round.
        """
        config = self._config
        now = self._clock()
        try:
            if self._eraser is not None and config.purge_after is not None:
                await self._eraser.purge_expired(
                    scope,
                    deleted_before=now - timedelta(seconds=config.purge_after),
                    limit=config.batch_size,
                )
            versions = 0
            events = 0
            purge_log = 0
            # Events first: a version stays while an event references it.
            while config.event_retention is not None:
                async with self._store.transaction(scope, write=True) as transaction:
                    pruned = await transaction.prune_events(
                        scope.key,
                        before=now - timedelta(seconds=config.event_retention),
                        limit=config.batch_size,
                    )
                events += pruned
                if pruned < config.batch_size:
                    break
            while config.max_versions is not None:
                async with self._store.transaction(scope, write=True) as transaction:
                    pruned = await transaction.prune_versions(
                        scope.key, keep=config.max_versions, limit=config.batch_size
                    )
                versions += pruned
                if pruned < config.batch_size:
                    break
            while True:
                async with self._store.transaction(scope, write=True) as transaction:
                    pruned = await transaction.prune_purge_log(
                        scope.key,
                        before=now - timedelta(seconds=config.purge_log_retention),
                        limit=config.batch_size,
                    )
                purge_log += pruned
                if pruned < config.batch_size:
                    break
        except Exception as exc:
            self._logger.error(
                "lifecycle_housekeeping_failed", scope=scope.key, error_type=type(exc).__name__
            )
            return
        if versions or events or purge_log:
            self._logger.info(
                "history_pruned",
                scope=scope.key,
                versions=versions,
                events=events,
                purge_log=purge_log,
            )

    async def _evict_purged(self, scope: Scope | None) -> None:
        if self._eraser is None:
            return
        try:
            await self._eraser.evict_purged(scope)
        except Exception as exc:
            self._logger.error("purge_eviction_failed", error_type=type(exc).__name__)

    async def tick(self) -> None:
        """One background round: maintenance, then indexing."""
        try:
            due = self._clock() - self._housekept_at >= self._housekeeping_interval
            await self.maintain(housekeeping=due)
            await self.run_once()
        except Exception as exc:
            info = ErrorInfo.from_exception(exc)
            self._logger.error(
                "lifecycle_tick_failed",
                error_type=type(exc).__name__,
                error_code=info.code,
                error=info.message,
                details=info.details,
            )

    async def start(self, *, rebuild: bool = False, rebuild_timeout: float | None = None) -> None:
        """Register the instance and start the background scheduler when enabled.

        With ``rebuild`` one lifecycle round runs before the scheduler starts, so
        ephemeral backends are rebuilt when this returns. ``rebuild_timeout`` bounds
        that round; on timeout the remaining work is left to the background rounds.
        A failed round stops the coordinator and re-raises.
        """
        if self._eraser is not None:
            await self._eraser.follow_purge_log()
        await self.maintain()
        if rebuild:
            try:
                async with asyncio.timeout(rebuild_timeout):
                    await self.run_once()
            except TimeoutError:
                self._logger.warning("startup_rebuild_timeout", timeout=rebuild_timeout)
            except BaseException:
                await self.stop()
                raise
        if self._config.background:
            self._scheduler = AsyncScheduler(
                SchedulerConfig(
                    callback=self.tick, interval=self._config.poll_interval, run_immediately=True
                )
            )
            await self._scheduler.start()

    async def stop(self) -> None:
        """Stop the scheduler and refresh engine, then deregister this instance.

        Deregistering purges the instance's metadata rows (coverage, visibility, pointers
        and generations of its non-durable units), whose data disappears with it.
        """
        shutdown = ShutdownOptions(cancel=True, wait=True)
        if self._scheduler is not None:
            await self._scheduler.stop(shutdown)
            self._scheduler = None
        if self._kicked is not None:
            self._kicked.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._kicked
        await self._refresh.close(shutdown)
        async with self._store.transaction(write=True) as transaction:
            await transaction.purge_instance(self._instance_id)
        self._logger.info("engine_instance_deregistered", instance_id=self._instance_id)

    def kick(self, scope: Scope) -> None:
        """Start a prompt scoped round (no-op without background scheduling)."""
        if self._scheduler is None or self._kicked is not None:
            return
        self._kicked = asyncio.create_task(self._kick_round(scope))

    async def _kick_round(self, scope: Scope) -> None:
        try:
            await self.run_once(scope)
        except Exception as exc:
            self._logger.error("lifecycle_round_failed", error_type=type(exc).__name__)
        finally:
            self._kicked = None

    @property
    def background(self) -> bool:
        """Whether a background scheduler is running."""
        return self._scheduler is not None

    # tasks ------------------------------------------------------------------------------
    async def request(
        self, scope: Scope, kind: TaskKind, units: Sequence[IndexUnit]
    ) -> LifecycleTaskRef:
        """Queue a BACKFILL or REBUILD task for ``units`` of ``scope``."""
        now = self._clock()
        task = LifecycleTask(
            task_id=random_id("task"),
            scope_key=scope.key,
            kind=kind,
            target={"units": [unit.name for unit in units]},
            state=TaskState.QUEUED,
            created_at=now,
            updated_at=now,
        )
        async with self._store.transaction(scope, write=True) as transaction:
            await transaction.ensure_scope(scope)
            await transaction.put_task(task, expected_revision=None)
            if kind == TaskKind.BACKFILL:
                for unit in units:
                    await self._reset_failed(transaction, scope, unit)
        self._logger.info(
            "lifecycle_task_queued",
            scope=scope.key,
            task_id=task.task_id,
            kind=kind.value,
            units=[unit.name for unit in units],
        )
        self.kick(scope)
        return LifecycleTaskRef(task_id=task.task_id, scope=scope, kind=kind)

    async def _reset_failed(self, transaction: Any, scope: Scope, unit: IndexUnit) -> None:
        key = unit.key(scope)
        while True:
            rows = await transaction.list_coverage(key, (CoverageState.FAILED,), limit=1000)
            if not rows:
                return
            now = self._clock()
            await transaction.upsert_coverage(
                [
                    row.model_copy(
                        update={"state": CoverageState.PENDING, "attempts": 0, "updated_at": now}
                    )
                    for row in rows
                ]
            )

    async def _settle_tasks(self, scope: Scope | None, result: RefreshResult) -> None:
        """Complete caught-up BACKFILL tasks; fail tasks whose units keep failing."""
        failed_ids = {
            execution.resource_id for execution in result.executions if not execution.succeeded
        }
        async with self._store.transaction(scope, write=False) as transaction:
            tasks = await transaction.list_tasks(
                scope_key=None if scope is None else scope.key,
                states=(TaskState.QUEUED, TaskState.RUNNING),
            )
            scopes = (
                {item.key: item for item in await transaction.list_scopes()}
                if scope is None
                else {scope.key: scope}
            )
        for task in tasks:
            task_scope = scopes.get(task.scope_key)
            if task_scope is None:
                continue  # pragma: no cover - tasks are created with their scope
            unknown = sorted(set(task_units(task)) - {unit.name for unit in self._units})
            if unknown:
                await self._finish(
                    task_scope,
                    task.task_id,
                    TaskState.FAILED,
                    ErrorInfo.from_exception(
                        LifecycleError(
                            "task targets units that are not configured",
                            details={"units": unknown},
                        )
                    ),
                )
                continue
            units = [unit for unit in self._units if unit.name in task_units(task)]
            if any(resource_id(task_scope, unit) in failed_ids for unit in units):
                await self._bump(task_scope, task.task_id)
            elif task.kind == TaskKind.BACKFILL and not [
                unit for unit in units if await self._indexer.needs_work(task_scope, unit)
            ]:
                await self._finish(task_scope, task.task_id, TaskState.SUCCEEDED)

    async def _finish(
        self, scope: Scope, task_id: str, state: TaskState, error: ErrorInfo | None = None
    ) -> None:
        async with self._store.transaction(scope, write=True) as transaction:
            task = await transaction.get_task(task_id)
            if task is None or task.state in _TERMINAL:
                return
            await transaction.put_task(
                task.model_copy(
                    update={"state": state, "error": error, "updated_at": self._clock()}
                ),
                expected_revision=task.row_revision,
            )

    async def _bump(self, scope: Scope, task_id: str) -> None:
        async with self._store.transaction(scope, write=True) as transaction:
            task = await transaction.get_task(task_id)
            if task is None or task.state in _TERMINAL:
                return
            attempts = task.attempts + 1
            failed = attempts >= self._config.max_attempts
            await transaction.put_task(
                task.model_copy(
                    update={
                        "attempts": attempts,
                        "state": TaskState.FAILED if failed else TaskState.RUNNING,
                        "error": ErrorInfo.from_exception(
                            LifecycleError("units did not reach coverage")
                        )
                        if failed
                        else None,
                        "updated_at": self._clock(),
                    }
                ),
                expected_revision=task.row_revision,
            )

    async def task_result(self, task_id: str, scope: Scope) -> LifecycleTaskResult:
        """Current state of a task."""
        async with self._store.transaction(scope, write=False) as transaction:
            task = await transaction.get_task(task_id)
        if task is None or task.scope_key != scope.key:
            raise LifecycleError("unknown lifecycle task", details={"task_id": task_id})
        return LifecycleTaskResult(
            task_id=task.task_id,
            kind=task.kind,
            state=task.state,
            attempts=task.attempts,
            error=task.error,
            details={"units": list(task_units(task))},
        )

    async def resolve_task_scope(self, ref: LifecycleTaskRef) -> Scope | None:
        """Resolve the persisted scope of a matching task reference without returning its state."""
        async with self._store.transaction(write=False) as transaction:
            task = await transaction.get_task(ref.task_id)
            if task is None or task.scope_key != ref.scope.key or task.kind != ref.kind:
                return None
            scope = await transaction.get_scope(task.scope_key)
            return scope if scope == ref.scope else None

    async def wait_for(self, task_id: str, scope: Scope) -> LifecycleTaskResult:
        """Wait for an authorized task, driving only its scope without a scheduler."""
        while True:
            result = await self.task_result(task_id, scope)
            if result.state in _TERMINAL:
                return result
            if self.background:
                await asyncio.sleep(min(self._config.poll_interval, 0.25))
            else:
                await self.run_once(scope)


__all__ = ["RETRYABLE", "LifecycleCoordinator", "resource_id"]
