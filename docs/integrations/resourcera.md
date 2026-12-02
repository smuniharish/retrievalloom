# resourcera

Keep a busy host stable: when memory or CPU runs short, new background work
waits instead of piling up threads.
[resourcera](https://pypi.org/project/resourcera/) provides this admission
control. RetrievalLoom uses it in the
[offloader](../guide/concepts/offloading.md): before a blocking job starts in a
thread, the job reserves capacity from a resourcera `ResourceManager`. A job that waits longer than
`OffloaderConfig.admission_wait_timeout` fails with `ResourceAdmissionError`;
its `details["reason"]` carries resourcera's rejection reason and
`details["timed_out"]` whether the wait ran out.

!!! note "Busy hosts and stale readings"
    Admission needs a fresh memory reading. Under CPU pressure resourcera samples
    every two intervals and a reading stays fresh for exactly two, so any delay in
    taking a sample leaves memory capacity briefly `"unknown or stale"`. Busy
    Python threads in the same process cause that delay by competing for the GIL.
    The derived default wait rides it out. Measured on a 20-core Windows host with
    4 callers and busy application threads, over 45 s per row:

    | Busy threads | Rejected, old 5 s wait | Rejected, derived 13 s wait |
    | --- | --- | --- |
    | 8 | 0 of 78 | 0 of 65 |
    | 12 | 12 of 35 | 0 of 34 |
    | 16 | 12 of 29 | 0 of 24 |
    | 20 | 12 of 22 | 4 of 16 |
    | 24 | 16 of 25 | 8 of 12 |

    From about one busy thread per core, the whole process is starved, including
    the event loop: 50 ms jobs then take over 10 s to be admitted. Rejections there
    are backpressure (`timed_out` is true) that a longer wait would only turn into
    latency. With `max_workers="auto"` the engine's own CPU-bound jobs stay low
    (at most 3 ran at once with 64 concurrent callers in the same measurement, with
    no rejections), so such contention comes from application threads. Run CPU-bound
    Python work in processes, or cap the engine's jobs with `max_cpu_jobs` when
    `max_workers` is a fixed number.

## Let the engine manage it

By default the engine creates, starts and closes its own `ResourceManager`
from `OffloaderConfig.resource_config`.

```python
from resourcera import ResourceConfig
from retrievalloom import EngineConfig, OffloaderConfig

config = EngineConfig(
    offloader=OffloaderConfig(
        memory_per_job="64MB",
        admission_wait_timeout=10.0,
        resource_config=ResourceConfig(max_concurrency=32),
    )
)
```

| `OffloaderConfig` field | Default | Meaning |
| --- | --- | --- |
| `memory_per_job` | `"16MB"` | Memory each job declares. |
| `cpu_per_job` | `None` | Optional CPU each job declares. Needs warm resourcera samples. |
| `admission_wait_timeout` | `None` | Seconds to wait for admission. `None` derives `provider_timeout_seconds + 4 × cpu_memory_interval_seconds` from the manager in use (13 s with resourcera defaults), long enough for resourcera to replace a sample that busy CPU-bound threads delayed or abandoned. Request deadlines still end the wait early. |
| `max_workers` | `auto` | Jobs running at once. `auto` sizes CPU-bound and I/O-bound jobs separately from the capacity the manager measures, up to `EngineLimits.max_offloader_workers` (512) and `resource_config.max_concurrency`. An integer fixes the pool size. |
| `max_cpu_jobs` | `None` | Engine-wide cap on CPU-bound jobs running at once. See [Optional CPU limits](../guide/concepts/offloading.md#optional-cpu-limits). |
| `workload_limits` | `{}` | Per-`WorkloadKind` caps on jobs running at once. |
| `max_concurrent_jobs_per_tenant` | `4` | Default per-tenant fair share. `TenantPolicy.max_concurrent_offloaded_jobs` overrides it per tenant. |
| `shutdown_timeout` | `30.0` | Seconds `close` waits for running threads. |
| `resource_config` | `ResourceConfig(cpu_budget_fraction=0.05, max_concurrency=512)` | Settings of the engine-owned manager. |

The manager also supplies capacity information for automatic ingestion and
lifecycle concurrency. See
[Automatic concurrency](../getting-started/configuration.md#automatic-concurrency).

## Share your own manager

To share one manager between the engine and the rest of your application,
start it yourself and pass it in `EngineResources`. The engine never starts or
closes it.

```python
import asyncio

from resourcera import ResourceManager
from retrievalloom import EngineResources, EngineSetup, RetrievalEngine


async def main() -> None:
    manager = ResourceManager()
    await manager.start()
    try:
        async with RetrievalEngine(
            EngineSetup(resources=EngineResources(resource_manager=manager))
        ) as engine:
            print((await engine.health()).status)
    finally:
        await manager.close()


asyncio.run(main())
```

`resource_config` is ignored when you pass a manager.

## Next steps

- See how jobs are scheduled in [Offloading and admission](../guide/concepts/offloading.md).
- Resolve `ResourceAdmissionError` with [Troubleshooting](../guide/troubleshooting.md).
