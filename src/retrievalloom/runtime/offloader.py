"""Runs blocking work off the event loop with fairness, admission control and timeouts."""

from __future__ import annotations

import asyncio
import functools
import os
from concurrent.futures import Executor, ThreadPoolExecutor
from enum import StrEnum
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import Field
from resourcera import (
    AdmissionRejectedError,
    LeaseReferenceRequest,
    ReservationRequest,
    ResourceConfig,
    ResourceError,
    ResourceLease,
    ResourceManager,
    WorkloadProfile,
    WorkloadRequirements,
)

from retrievalloom._logging import get_logger
from retrievalloom.domain.base import FrozenModel
from retrievalloom.errors import LifecycleError, OperationTimeoutError, ResourceAdmissionError
from retrievalloom.runtime.concurrency import (
    AdaptiveLimiter,
    AutoConcurrency,
    Concurrency,
    concurrency_maximum,
)

if TYPE_CHECKING:
    from collections.abc import Callable

_log = get_logger("runtime.offloader")


class WorkloadKind(StrEnum):
    """Kinds of blocking work, mapped to resource profiles."""

    IO_RETRIEVAL = "io_retrieval"
    FUZZY_MATCH = "fuzzy_match"
    SPARSE_INDEX = "sparse_index"
    SPARSE_QUERY = "sparse_query"
    KEYWORD_BUILD = "keyword_build"
    KEYWORD_QUERY = "keyword_query"
    VECTOR = "vector"
    EMBEDDING = "embedding"
    RERANK = "rerank"
    NLI = "nli"
    GRAPH_QUERY = "graph_query"
    STRUCTURE_INDEX = "structure_index"
    STRUCTURE_QUERY = "structure_query"
    HASHING = "hashing"
    EMBEDDING_VALIDATION = "embedding_validation"


_IO_KINDS = frozenset(
    {WorkloadKind.IO_RETRIEVAL, WorkloadKind.GRAPH_QUERY, WorkloadKind.STRUCTURE_QUERY}
)
DEFAULT_MAX_WORKERS = 512
"""Default ``EngineLimits.max_offloader_workers``."""
_IO_FLOOR = 8


def _cpu_floor() -> int:
    return min(8, max(2, os.cpu_count() or 2))


class OffloaderConfig(FrozenModel):
    """Offloader settings.

    Attributes:
        max_workers: Jobs running at once. ``AutoConcurrency`` (the default, also
            accepted as ``"auto"``) sizes CPU-bound and I/O-bound jobs separately from
            measured host capacity: CPU-bound jobs start at ``min(8, cpu_count)``
            (at least 2), I/O-bound jobs at 8, and both may grow to the maximum
            (``EngineLimits.max_offloader_workers`` by default, and never above
            ``resource_config.max_concurrency``). An integer fixes the size of the
            engine-owned thread pool, as in 0.1.
        max_concurrent_jobs_per_tenant: Default per-tenant fair-share limit; a tenant's
            ``TenantPolicy.max_concurrent_offloaded_jobs`` overrides it.
        admission_wait_timeout: Seconds to wait for resourcera admission. ``None`` (the
            default) derives it from the resource manager in use as
            ``provider_timeout_seconds + 4 * cpu_memory_interval_seconds`` (13 s with
            resourcera defaults). Under CPU pressure resourcera samples every two
            intervals and a reading stays fresh for exactly two, so any delay in taking
            a sample (for example busy Python threads competing for the GIL) leaves
            memory capacity briefly "unknown or stale"; the derived wait outlasts an
            abandoned sample plus one pressured cycle. It cannot help once busy threads
            starve the whole process, including the event loop; rejections there are
            backpressure (``details["timed_out"]`` is true). A caller's deadline or
            cancellation still ends the wait early.
        memory_per_job: Memory requirement declared per job.
        cpu_per_job: Optional CPU requirement (needs warm resourcera samples).
        shutdown_timeout: Seconds ``close`` waits for running threads.
        max_cpu_jobs: Engine-wide cap on CPU-bound jobs running at once, across
            tenants (``None`` = no cap). CPU-bound Python code holds the GIL, and every
            extra thread competing for it delays the event loop thread; jobs over the
            cap wait on the loop without holding an executor thread.
        workload_limits: Per-kind caps on jobs running at once, across tenants, for
            example ``{WorkloadKind.EMBEDDING: 1}``.
        resource_config: Settings for the engine-owned resourcera manager. The default
            raises resourcera's monitoring CPU budget to 5% so transient sampling
            spikes on busy hosts do not suspend admission, and allows 512 concurrent
            leases so automatic sizing can reach the default maximum.
    """

    max_workers: Concurrency = Field(default_factory=AutoConcurrency)
    max_cpu_jobs: int | None = Field(default=None, ge=1)
    workload_limits: dict[WorkloadKind, Annotated[int, Field(ge=1)]] = Field(default_factory=dict)
    max_concurrent_jobs_per_tenant: int = Field(default=4, ge=1)
    admission_wait_timeout: float | None = Field(default=None, gt=0)
    memory_per_job: str = "16MB"
    cpu_per_job: float | None = Field(default=None, gt=0)
    shutdown_timeout: float = Field(default=30.0, gt=0)
    resource_config: ResourceConfig = Field(
        default_factory=lambda: ResourceConfig(
            cpu_budget_fraction=0.05, max_concurrency=DEFAULT_MAX_WORKERS
        )
    )


type _Permit = asyncio.Semaphore | AdaptiveLimiter


def _release_slots(slots: list[_Permit]) -> None:
    for semaphore in reversed(slots):
        semaphore.release()


class Offloader:
    """Executes synchronous callables in an executor without blocking the loop.

    Permits (tenant, workload and CPU semaphores and the resourcera lease) are released
    by the executor future's completion, not by the awaiting coroutine, so cancelling or
    timing out a caller never over-commits capacity while the thread is still running.

    Args:
        config: Offloader settings.
        executor: Application-owned executor; the engine creates and owns one otherwise.
        resource_manager: Application-owned resourcera manager; engine-owned otherwise.
        tenant_limit: Optional callable returning the per-tenant job limit (``None``
            falls back to ``max_concurrent_jobs_per_tenant``).
        max_workers_ceiling: Maximum of automatic ``max_workers`` when it sets none.
    """

    def __init__(
        self,
        config: OffloaderConfig | None = None,
        *,
        executor: Executor | None = None,
        resource_manager: ResourceManager | None = None,
        tenant_limit: Callable[[str], int | None] | None = None,
        max_workers_ceiling: int = DEFAULT_MAX_WORKERS,
    ) -> None:
        self._config = config or OffloaderConfig()
        self._executor = executor
        self._owns_executor = executor is None
        self._resources = resource_manager
        self._owns_resources = resource_manager is None
        self._tenant_limit = tenant_limit
        self._ceiling = max_workers_ceiling
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        self._cpu_semaphore = (
            asyncio.Semaphore(self._config.max_cpu_jobs)
            if self._config.max_cpu_jobs is not None
            else None
        )
        self._kind_semaphores = {
            kind: asyncio.Semaphore(limit) for kind, limit in self._config.workload_limits.items()
        }
        self._limiters: dict[str, AdaptiveLimiter] = {}
        self._cpu_limiter: AdaptiveLimiter | None = None
        self._io_limiter: AdaptiveLimiter | None = None
        self._outstanding: set[asyncio.Future[Any]] = set()
        self._releases: set[asyncio.Task[None]] = set()
        self._started = False
        self._closed = False
        self._resources_closed = False
        self._admission_wait = self._config.admission_wait_timeout

    @property
    def resource_manager(self) -> ResourceManager | None:
        """Resource manager in use (after ``start``)."""
        return self._resources

    @property
    def outstanding(self) -> int:
        """Number of jobs whose threads have not finished."""
        return len(self._outstanding)

    async def start(self) -> None:
        """Create engine-owned executor and resource manager (idempotent)."""
        if self._started:
            return
        if self._resources is None:
            self._resources = ResourceManager(self._config.resource_config)
        if self._owns_resources:
            await self._resources.start()
        if self._admission_wait is None:
            sampling = self._resources.config
            self._admission_wait = (
                sampling.provider_timeout_seconds + 4 * sampling.cpu_memory_interval_seconds
            )
        setting = self._config.max_workers
        workers = concurrency_maximum(setting, self._ceiling)
        if isinstance(setting, AutoConcurrency):
            leases = self._resources.config.max_concurrency
            setting = setting.model_copy(update={"maximum": min(workers, leases)})
            self._cpu_limiter = self._register(
                AdaptiveLimiter.from_setting(
                    "offloader.cpu",
                    setting,
                    floor=_cpu_floor(),
                    ceiling=workers,
                    requirements=self._sizing(WorkloadProfile.CPU_BOUND),
                )
            )
            self._io_limiter = self._register(
                AdaptiveLimiter.from_setting(
                    "offloader.io",
                    setting,
                    floor=_IO_FLOOR,
                    ceiling=workers,
                    requirements=self._sizing(WorkloadProfile.IO_BOUND),
                )
            )
        if self._executor is None:
            # Threads start lazily, so an automatic pool only grows to the peak in use.
            self._executor = ThreadPoolExecutor(
                max_workers=workers, thread_name_prefix="retrievalloom"
            )
        self._started = True
        try:
            for limiter in self._limiters.values():
                await limiter.start(self._resources)
        except BaseException:
            await self.close()
            raise

    def _sizing(self, profile: WorkloadProfile) -> WorkloadRequirements:
        cpu = self._config.cpu_per_job or 1.0
        return WorkloadRequirements(
            cpu=cpu if profile is WorkloadProfile.CPU_BOUND else None,
            memory=self._config.memory_per_job,  # type: ignore[arg-type]
            profile=profile,
        )

    def _register(self, limiter: AdaptiveLimiter) -> AdaptiveLimiter:
        if limiter.name in self._limiters:
            raise LifecycleError("duplicate limiter", details={"limiter": limiter.name})
        self._limiters[limiter.name] = limiter
        return limiter

    async def limiter(
        self,
        name: str,
        setting: int | AutoConcurrency,
        *,
        floor: int,
        ceiling: int,
        requirements: WorkloadRequirements,
    ) -> AdaptiveLimiter:
        """Create a limiter adjusted with this offloader's resource manager.

        The limiter stops adjusting when the offloader closes.

        Raises:
            LifecycleError: Before ``start``, after ``close`` or for a duplicate name.
        """
        if not self._started or self._closed:
            raise LifecycleError("offloader is not running")
        limiter = self._register(
            AdaptiveLimiter.from_setting(
                name, setting, floor=floor, ceiling=ceiling, requirements=requirements
            )
        )
        assert self._resources is not None
        await limiter.start(self._resources)
        return limiter

    def concurrency(self) -> dict[str, dict[str, Any]]:
        """State of every limiter, keyed by name."""
        return {name: limiter.state() for name, limiter in self._limiters.items()}

    def _semaphore(self, tenant: str) -> asyncio.Semaphore:
        semaphore = self._semaphores.get(tenant)
        if semaphore is None:
            limit = self._tenant_limit(tenant) if self._tenant_limit is not None else None
            semaphore = asyncio.Semaphore(
                self._config.max_concurrent_jobs_per_tenant if limit is None else limit
            )
            self._semaphores[tenant] = semaphore
        return semaphore

    def _requirements(self, kind: WorkloadKind) -> WorkloadRequirements:
        profile = WorkloadProfile.IO_BOUND if kind in _IO_KINDS else WorkloadProfile.CPU_BOUND
        return WorkloadRequirements(
            cpu=self._config.cpu_per_job,
            memory=self._config.memory_per_job,  # type: ignore[arg-type]
            profile=profile,
        )

    async def run[T](
        self,
        kind: WorkloadKind,
        fn: Callable[..., T],
        /,
        *args: Any,
        tenant: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109 - deadline must not cancel the thread
        executor: Executor | None = None,
    ) -> T:
        """Run ``fn(*args)`` in an executor under fairness, admission and a deadline.

        Args:
            kind: Workload kind (selects the resource profile).
            fn: Synchronous callable.
            *args: Positional arguments for ``fn``.
            tenant: Tenant whose fair-share semaphore applies; ``None`` uses a shared pool.
            timeout: Seconds before ``OperationTimeoutError``; the thread keeps running.
            executor: Dedicated executor (for thread-affine libraries).

        Raises:
            LifecycleError: Before ``start`` or after ``close``.
            ResourceAdmissionError: When resourcera rejects the job.
            OperationTimeoutError: When the deadline passes.
        """
        if not self._started or self._closed:
            raise LifecycleError("offloader is not running")
        manager = self._resources
        assert manager is not None
        slots = await self._acquire_slots(kind, tenant or "")
        try:
            lease = await manager.reserve(
                ReservationRequest(
                    requirements=self._requirements(kind),
                    wait=True,
                    wait_timeout_seconds=self._admission_wait,
                )
            )
        except (AdmissionRejectedError, ResourceError) as exc:
            _release_slots(slots)
            raise ResourceAdmissionError(
                "resource admission rejected the job",
                details={
                    "workload": kind.value,
                    "reason": str(exc),
                    "timed_out": isinstance(exc, AdmissionRejectedError) and exc.timed_out,
                },
            ) from exc
        except BaseException:
            _release_slots(slots)
            raise
        loop = asyncio.get_running_loop()
        try:
            future = loop.run_in_executor(executor or self._executor, functools.partial(fn, *args))
        except BaseException:
            _release_slots(slots)
            self._release_lease(manager, lease)
            raise
        self._outstanding.add(future)
        future.add_done_callback(functools.partial(self._finished, slots, manager, lease))
        try:
            async with asyncio.timeout(timeout):
                return await asyncio.shield(future)
        except TimeoutError as exc:
            limiter = self._limiter_for(kind)
            if limiter is not None:
                limiter.signal_overload(f"{kind.value} job exceeded its deadline")
            raise OperationTimeoutError(
                "offloaded job exceeded its deadline", details={"workload": kind.value}
            ) from exc

    def _limiter_for(self, kind: WorkloadKind) -> AdaptiveLimiter | None:
        return self._io_limiter if kind in _IO_KINDS else self._cpu_limiter

    async def _acquire_slots(self, kind: WorkloadKind, tenant: str) -> list[_Permit]:
        """Acquire the tenant, workload, CPU and capacity slots, always in that order."""
        wanted: list[_Permit] = [self._semaphore(tenant)]
        if kind in self._kind_semaphores:
            wanted.append(self._kind_semaphores[kind])
        if self._cpu_semaphore is not None and kind not in _IO_KINDS:
            wanted.append(self._cpu_semaphore)
        limiter = self._limiter_for(kind)
        if limiter is not None:
            wanted.append(limiter)
        acquired: list[_Permit] = []
        try:
            for semaphore in wanted:
                await semaphore.acquire()
                acquired.append(semaphore)
        except BaseException:
            _release_slots(acquired)
            raise
        return acquired

    def _finished(
        self,
        slots: list[_Permit],
        manager: ResourceManager,
        lease: ResourceLease,
        future: asyncio.Future[Any],
    ) -> None:
        self._outstanding.discard(future)
        _release_slots(slots)
        if not future.cancelled():
            future.exception()  # mark retrieved; the awaiting caller (if any) re-raises it
        if self._owns_resources and self._resources_closed:
            return  # closing the engine-owned manager already discarded every lease
        self._release_lease(manager, lease)

    def _release_lease(self, manager: ResourceManager, lease: ResourceLease) -> None:
        task = asyncio.get_running_loop().create_task(self._release(manager, lease))
        self._releases.add(task)
        task.add_done_callback(self._releases.discard)

    @staticmethod
    async def _release(manager: ResourceManager, lease: ResourceLease) -> None:
        try:
            await manager.release(LeaseReferenceRequest(lease_id=lease.id))
        except Exception:
            _log.warning("offloader.lease_release_failed", lease_id=lease.id, exc_info=True)

    async def close(self) -> None:
        """Wait for running jobs (bounded) and close engine-owned resources (idempotent).

        Threads still running after ``shutdown_timeout`` keep their permits until they
        finish; their leases are then released on the event loop if it is still running.
        An application-owned resource manager therefore gets every lease back; an
        engine-owned one is closed, which discards the remaining leases with it.
        """
        if self._closed:
            return
        self._closed = True
        for limiter in self._limiters.values():
            await limiter.close()
        if self._outstanding:
            _done, pending = await asyncio.wait(
                set(self._outstanding), timeout=self._config.shutdown_timeout
            )
            if pending:
                _log.warning("offloader.shutdown_timeout", pending=len(pending))
        if self._releases:
            await asyncio.gather(*self._releases, return_exceptions=True)
        if self._owns_executor and isinstance(self._executor, ThreadPoolExecutor):
            self._executor.shutdown(wait=False, cancel_futures=True)
        if self._owns_resources and self._resources is not None and self._started:
            self._resources_closed = True
            await self._resources.close()
