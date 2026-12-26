# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.1] - 2026-12-26

### Added

- `list_ids(ListDocumentIdsRequest(...))` pages through stored document IDs in
  one scope. It includes tombstones by default and requires the `LIST_IDS`
  action and unrestricted document visibility.

### Changed

- `LifecycleRoundRequest` now requires a scope. Replace unscoped calls with
  `run_global_lifecycle_once(GlobalLifecycleRoundRequest(principal=...))` and
  explicitly grant `Action.ADMIN_LIFECYCLE` through `AccessPolicyABC.authorize_global`.
- Policies that enumerate allowed actions should grant `Action.WAIT` and
  `Action.LIFECYCLE_ROUND` where appropriate. Task waits and scoped rounds accept
  the application's authenticated `principal`.
- Custom metadata stores need `MetadataTransactionABC.purge_scoped_expired_leases`
  for scoped maintenance; the engine never falls back to global lease cleanup.
- Updated dependencies and the lockfile against PyPI, including Qdrant Client
  1.21, RapidFuzz 4, and LadybugDB 0.24.
- With refresh-engine 3, custom `EngineResources.metrics` sinks now receive a
  `MetricMeasurement` in each `increment` and `observe` call.
- Updated the AGXAI integration and examples for `XAIConfig`, typed run requests,
  and provenance recorded in the active run.

### Fixed

- Task waits authorize against the task's persisted scope. Scoped lifecycle
  rounds no longer maintain leases, retry work, or evict purged objects from
  other scopes, and overlapping rounds return separate results.
- Scope registration can be retried after a transaction rolls back. The
  shared scope cache is only updated after commit.

### Security

- Requests with a mandatory access-policy row filter skip graph search because
  traversal cannot verify visibility along the entire path. Caller-supplied
  search filters still work with graph search.
- The FastAPI example requires an explicit authenticator for tenant endpoints.
  The simulated identity header remains available only in the local CLI demo.
- Example data services publish their ports on loopback only.

## [1.1.0] - 2026-12-03

### Added

- `MetadataTransactionABC.list_deleted_coverage` returns the coverage rows of a
  unit whose document is deleted or gone. The base class pages through
  `list_coverage`; the SQLite and PostgreSQL stores answer it with one query.

### Changed

- `In` filters look values up in a hash index built once per filter, so
  matching costs the same with ten values or a hundred thousand. Matching rules
  are unchanged: `True` never matches `1`, `1` matches `1.0`, and list values
  match item by item.
- Indexing passes are faster. An incremental pass reads each document's
  objects once across all versions, and removing deleted documents queries
  only deleted documents instead of scanning pending coverage.

### Fixed

- Deleted documents are removed from the index even when more than 10,000
  other documents are waiting to be indexed.

## [1.0.0] - 2026-12-03

This release corrects the public API and several correctness defects. It is
intentionally not backward compatible; see "Migration from 0.2" below.

### Added

- Live PyPI download badges in the README and documentation home page.
- Typed, immutable request models, one per public operation:
  `IngestionRequest`, `RetrievalRequest`, `DeleteRequest`, `PurgeRequest`,
  `BackfillRequest`, `RebuildRequest`, `StatusRequest`, `TaskWaitRequest` and
  `LifecycleRoundRequest`. Invalid requests fail at construction; scalar
  fields are strict (for example `top_k="5"` or `top_k=True` is rejected rather
  than coerced).
- `GraphDirection` (`outgoing`, `incoming`, `both`) on
  `GraphChannelConfig.direction`. Relationships declared `directed=False` are
  walkable from either endpoint.
- Graph entities and relationships keep every property observation with its
  source document and version, and report conflicting values
  instead of choosing one.
- Structure expansion: `StructureChannelConfig.expand` adds the parent, child,
  sibling or path nodes of the best structural matches as lower-ranked context,
  subject to the same scope and filters. It is off by default.
- Snapshot-consistent reads: a retrieval keeps seeing the document versions
  visible when it started, and superseded index entries are kept until every
  in-process reader of that snapshot has finished.
- `verify_setup.py` reports degraded capabilities as `WARN`, validates an
  `EngineConfig` file with `--config`, and supports `--require-reranker` and
  `--strict`.

### Changed

- An engine is built from one frozen `EngineSetup(config=..., components=...,
  resources=..., engine_id=...)`, passed as the only argument to either
  `RetrievalEngine(setup)` or `create_retrieval_engine(setup)`. Every field has
  a default, so `EngineSetup()` gives an all-defaults engine. A field of the
  wrong type or an invalid `engine_id` fails when the setup is built. The
  engine exposes the setup as `engine.setup`.
- `RetrievalEngine.close()` stops admitting operations, drains active ones
  within `shutdown_timeout`, cancels and awaits the rest, and only then closes
  the components the engine owns. Injected components are never closed.
- The offloader releases each concurrency slot and RESOURCERA reservation
  exactly once, after the worker finishes, even when the caller timed out or
  was cancelled.
- `OffloaderConfig.admission_wait_timeout` defaults to `None`, which derives
  the wait from the resource manager in use (`provider_timeout_seconds + 4 ×
  cpu_memory_interval_seconds`, 13 s with resourcera defaults). The previous
  fixed 5 s was shorter than resourcera's own sampling cycle under host
  pressure, so a delayed memory sample turned into "capacity unknown or stale"
  rejections. In a measurement with 12–16 busy application threads on a 20-core
  host, rejections fell from about 40% to none. From about one busy thread per
  core the process itself is starved and rejections remain as backpressure.
  `ResourceAdmissionError.details` now includes resourcera's `reason` and
  `timed_out`.
- Upgraded to agxai 2, refresh-engine 2, resourcera 0.5 and ladybug 0.23, and
  every other direct dependency to its latest stable release. Ladybug's buffer
  pool defaults to the backend's own size (`buffer_pool_size=None`).
- `verify_setup.py` reads every version constraint from the installed package
  metadata instead of a hardcoded copy.
- Removed the unsupported Python 3.15 CI canary.
- Deduplication now merges only repeated references to the same scoped object;
  independent documents remain separate even when their content matches.
- Documents reject duplicate representation kinds and invalid or ambiguous chunk
  and structure hierarchies. Transformation provenance participates in version
  hashes, so previously ingested documents with it receive a new version on reingestion.

### Removed

- Keyword-argument forms of every public engine method.
- The configuration keywords of `create_retrieval_engine` (`ingestion=`,
  `retrieval=`, `lifecycle=`, `offloader=`, `limits=`, `health_timeout=`,
  `log_content=`) and its `components=`, `resources=` and `engine_id=`
  keywords, plus the positional `config, components, resources` and
  `engine_id=` arguments of `RetrievalEngine`. Both take one `EngineSetup`.
- The hash-based and near-duplicate deduplicators that merged independent sources.
- The `max_concurrent_cpu_jobs` alias of
  `TenantPolicy.max_concurrent_offloaded_jobs`.

### Migration from 0.2

- Wrap arguments in the matching request: `engine.retrieve(query, scope=s)`
  becomes `engine.retrieve(RetrievalRequest(query=query, scope=s))`, and
  `engine.ingest(docs, scope=s)` becomes
  `engine.ingest(IngestionRequest(documents=docs, scope=s))`.
- Move factory keywords into one `EngineSetup`:
  `create_retrieval_engine(retrieval=r, lifecycle=l, components=c,
  resources=res, engine_id="search")` becomes
  `create_retrieval_engine(EngineSetup(config=EngineConfig(retrieval=r,
  lifecycle=l), components=c, resources=res, engine_id="search"))`, and
  `RetrievalEngine(config, components)` becomes
  `RetrievalEngine(EngineSetup(config=config, components=components))`.
- Rename `TenantPolicy(max_concurrent_cpu_jobs=n)` to
  `TenantPolicy(max_concurrent_offloaded_jobs=n)`.
- Graph traversal now follows relationship direction (`outgoing` by default).
  Set `GraphChannelConfig(direction=GraphDirection.BOTH)` for the previous
  undirected walk, or declare relationships with `directed=False`.
- Request validation errors are `pydantic.ValidationError` raised when the
  request is built.

## [0.2.0]

### Added

- `EngineLimits` lets applications raise the configurable upper bounds for
  retrieval, indexing, lifecycle and offloading settings.
- `AutoConcurrency` sizes ingestion, lifecycle and offloader concurrency from
  available host capacity. Applications can still set a fixed integer.
- Health reports include the current concurrency state.
- `RetrievalEngine.purge()` physically erases documents. Retention settings
  cover document versions and ingestion events, preserving versions referenced
  by retained events.
- Engines sharing a metadata store learn about erasures and remove affected
  entries from their local indexes.
- Retryable indexing failures are retried automatically with configurable
  backoff.
- Search channels can be enabled or disabled between engine runs. Newly
  enabled channels can index existing documents; `backfill` and `rebuild`
  remain available for explicit lifecycle control.
- `SparseQuery.text` preserves the original query for learned-sparse models.
- Runnable channel-combination examples demonstrate enabling methods and
  channels at startup and later in the document lifecycle.
- Agent Skills help coding assistants use RetrievalLoom and implement custom
  components.

### Changed

- The package is classified as Production/Stable.
- Minimum direct dependency versions have been raised to the currently
  resolved releases. The optional examples group bounds Transformers below 6,
  matching FlagEmbedding's declared compatibility, and FastAPI below 1.
- Ingestion, indexing, retrieval and document lifecycle operations use
  batched store operations where supported, reducing corpus-wide work during
  incremental updates.
- The default in-memory indexes are updated incrementally and rebuilt from
  durable metadata after restart.
- Documentation and examples clarify channel configuration, storage choices,
  lifecycle behavior, resource limits and evidence provenance.

### Migration from 0.1

- Upgrade existing installations to meet the new minimum dependency versions;
  applications with tighter dependency constraints may need to update them.
- Settings that previously exceeded fixed limits are accepted after raising
  the corresponding field in `EngineLimits`.
- To retain fixed concurrency, set integer values for
  `IngestionConfig.concurrency`, `LifecycleConfig.max_concurrency` and
  `OffloaderConfig.max_workers`.
- Configure offloaded-job limits using `TenantPolicy.max_concurrent_offloaded_jobs`.

## [0.1.1]

### Added

- The async `RetrievalEngine` API for ingestion, retrieval, deletion, erasure,
  lifecycle tasks, health and shutdown.
- Validated document, scope, representation, evidence and provenance models.
- Keyword, fuzzy, BM25 and vector retrieval, with optional graph and structure
  channels.
- Evidence fusion, optional reranking and NLI, source citations and explicit
  result statuses and warnings.
- SQLite and PostgreSQL metadata stores, Qdrant vector storage, and abstract
  base classes for custom components.
- Ingestion, backfill, rebuild, deletion, retention and erasure workflows.
- Resource-aware offloading, structured logging and optional provenance
  recording.
- Adapter contract kits, runnable examples and Agent Skills.
