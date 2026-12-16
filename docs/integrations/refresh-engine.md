# refresh-engine

Send RetrievalLoom's metrics to your monitoring system, and understand how
background indexing is scheduled.
[refresh-engine](https://pypi.org/project/refresh-engine/) supports
background indexing, retries and timeouts. RetrievalLoom manages it
internally; applications configure lifecycle behavior through
`LifecycleConfig`. Applications may implement `MetricsSink` to receive
metrics.

## How indexing rounds run

Lifecycle settings control how often indexing runs, how many units can be
processed concurrently, and how failed work is retried:

| Setting | Effect |
| --- | --- |
| `max_concurrency` | Maximum concurrent indexing work. |
| `max_attempts` | Attempts for retryable failures. |
| `unit_timeout` | Maximum time allowed for one indexing operation. |
| `poll_interval` | Interval between background indexing rounds. |

A round runs on the scheduler's tick, after a write (`ingest`, `delete`), or
when you call `engine.run_lifecycle_once(LifecycleRoundRequest(scope=scope, principal=principal))`.
Manual scoped rounds discover work only in the authorized scope. Overlapping
rounds queue instead of merging, so each caller receives its own results.
For explicitly authorized global rounds, see
[Generations and coverage](../guide/concepts/lifecycle.md).

## Collect metrics

Pass a refresh-engine `MetricsSink` as `EngineResources(metrics=...)`. The
default discards everything. The engine records:

| Name | Kind | Attributes |
| --- | --- | --- |
| `retrievalloom.retrieval.requests` | counter | `status` |
| `retrievalloom.retrieval.duration_ms` | observation | `status` |
| `retrievalloom.retrieval.method_ms` | observation | `method` |

Components also receive the sink as `context.metrics` in `initialize`.
With refresh-engine 3, each sink method receives one `MetricMeasurement`
containing the name, numeric value, and attributes.

```python
import asyncio

from refresh_engine import MetricMeasurement, MetricsSink
from retrievalloom import (
    DocumentInput,
    EngineResources,
    EngineSetup,
    IngestionRequest,
    RetrievalEngine,
    RetrievalRequest,
    Scope,
    TextRepresentation,
)


class PrintMetrics(MetricsSink):
    async def increment(self, measurement: MetricMeasurement[int], /) -> None:
        print("count", measurement.name, measurement.value, dict(measurement.attributes))

    async def observe(self, measurement: MetricMeasurement[float], /) -> None:
        print("observe", measurement.name, measurement.value, dict(measurement.attributes))


async def main() -> None:
    scope = Scope(tenant_id="acme")
    async with RetrievalEngine(
        EngineSetup(resources=EngineResources(metrics=PrintMetrics()))
    ) as engine:
        await engine.ingest(
            IngestionRequest(
                documents=[
                    DocumentInput(id="a", representations=[TextRepresentation(text="hello world")])
                ],
                scope=scope,
            )
        )
        await engine.retrieve(RetrievalRequest(query="hello", scope=scope))


asyncio.run(main())
```

Both methods are awaited on the request path; keep them fast or hand the
values to a queue.

## Next steps

- Trace requests end to end with the [Jaeger example](../examples/observability-jaeger.md).
- Learn how rounds keep indexes current in
  [Generations and coverage](../guide/concepts/lifecycle.md).
