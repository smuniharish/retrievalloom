# Examples

Start from a working program that matches your use case. Each script in the
repository's `examples/` directory models a real deployment, such as a support help
center, a multi-tenant SaaS, an HTTP service or a fact-checker. Each is a
self-contained `async def main()` program that prints what it finds and why.

Run them from the repository root:

```bash
python examples/quickstart.py
```

## Scenarios

Pick the scenario closest to your application:

| Example | Use case | What it shows | Needs |
| --- | --- | --- | --- |
| [Quickstart](quickstart.md) | First search | In-memory engine; ingest, retrieve, sources, provenance, a metadata filter | base install |
| [Customer support](customer-support.md) | Help-center search | Keyword, typo-tolerant, BM25 and bge-m3 semantic search on Qdrant, merged with RRF and reranked; filters, per-request settings, cache | models, Qdrant |
| [Multi-tenant SaaS](multi-tenant-saas.md) | One engine, many customers | Tenants and collections, a role-based access policy that denies cross-tenant access, quotas, a JSONL audit log | base install |
| [Document lifecycle](document-lifecycle.md) | Operating a corpus | Updates, deletes, `purge`, adding semantic search later with `backfill`, `rebuild` after a model change, status, health | models, pgvector |
| [Knowledge graph](knowledge-graph.md) | Platform/ops Q&A | Entity extraction and alias normalization, graph channel on Neo4j (or LadybugDB), graph + index fusion | `graph` extra; Neo4j optional |
| [Policy manual](policy-manual.md) | Long structured documents | Structure channel over a sectioned policy and a custom consolidator | `structure` extra |
| [Fact checking](fact-checking.md) | Claim verification | `RetrievalRequest(..., claims=[...])`, cross-encoder relevance, NLI verdicts, contradictions | models |
| [HTTP service](http-service.md) | Retrieval as a service | FastAPI app with engine lifespan, an authentication hook, error mapping and a local Postman demo | `examples` group |
| [Observability with Jaeger](observability-jaeger.md) | Tracing in production | agxai `OpenTelemetryObservability`, OTLP export to Jaeger, trace ids in structlog | Jaeger optional |
| [Durable restart](durable-restart.md) | Restarts and deploys | `data_dir` SQLite metadata + Qdrant vectors and learned-sparse index reused across processes | models, Qdrant |
| [Pre-chunked and multi-representation](prechunked-and-multi-representation.md) | Bring your own chunks | Your own chunks with spans and pages, plus a section tree for the structure channel | `structure` extra |
| [Channel combinations](channel-combinations.md) | Choosing search methods | The same queries run with different combinations of methods and channels, and how each combination changes the results | varies by combination |
| [agxai provenance](agxai-provenance.md) | Audit trail | Ingestion, deletion and retrieval recorded on an agxai run with provenance links | base install |

## Custom components

The scenarios use the custom components in `examples/adapters/`: production-style
adapters you can copy into your own code. Each one implements a library contract. Together they cover almost every extension point: embeddings, a
learned-sparse index, reranking, NLI, graph and vector stores, tokenizer, keyword
dictionary, cache, access policy, provenance, fusion, score normalization, deduplication,
consolidation, and graph extraction and normalization. Each one passes its contract kit
from `retrievalloom.testing`. See [Custom components](adapters.md).

## Services and settings

Some examples use real models and services. The live examples read `RL_EXAMPLES_<NAME>`, falling back to the test suite's
`RL_TEST_<NAME>`. When a setting is missing, the example prints what to set and exits
with status 0.

| Setting | Example value | Used by |
| --- | --- | --- |
| `MODELS_DIR` | `models` (the default when the folder exists) | customer support, lifecycle, fact checking, durable restart |
| `QDRANT_URL` | `http://localhost:6333` | customer support, durable restart |
| `PGVECTOR_DSN` | `postgresql://rl:rl@localhost:55433/rl` | document lifecycle |
| `NEO4J_URL` | `bolt://localhost:7687` (user `neo4j`, password `retrievalloom`; override with `NEO4J_USER`/`NEO4J_PASSWORD`) | knowledge graph |
| `OTLP_URL` | `http://localhost:4318` | observability |
| `JAEGER_URL` | `http://localhost:16686` | observability (UI link), Jaeger live test |

The models directory holds one folder per model, as downloaded from Hugging Face:
`bge-m3`, `bge-reranker-v2-m3` and `UltraBERT-150M-nli`. Nothing is downloaded at run
time. The model adapters use `FlagEmbedding` and `transformers`, which are in the
`examples` dependency group (`uv sync --group examples`), together with FastAPI, uvicorn,
httpx, asyncpg, the `neo4j` driver and the OpenTelemetry SDK and OTLP exporter.

Start the local services with the examples' Compose file. It uses versioned
images and publishes ports on `127.0.0.1`. The example credentials and services
are for local development. Do not expose them on a shared network.

```bash
podman compose -f examples/compose.yaml up -d   # or: docker compose -f ... up -d
```

```yaml title="examples/compose.yaml"
--8<-- "examples/compose.yaml"
```

## Tests

Every example is tested, so the code on these pages runs as shown.
`tests/examples/test_examples.py` runs every script as a subprocess and asserts on what it
prints, such as rankings, denials, verdicts and span trees, not just the exit code. It
also drives the FastAPI app in-process through `httpx.ASGITransport`.
`tests/examples/test_adapters.py` runs the contract kits for the offline adapters. Both
carry the `examples` marker.

The live tests carry `live` (plus `models`, `qdrant` or `graph`). They are skipped
unless their settings are present:

- `tests/live/test_example_models.py`: bge-m3 embeddings, the learned-sparse index on
  Qdrant, the cross-encoder and NLI, each against its kit;
- `tests/live/test_example_stores.py`: the Neo4j and pgvector stores against their kits;
- `tests/live/test_example_jaeger.py`: checks through the Jaeger query API that the
  spans arrived.

```bash
python -m pytest tests/examples -m "not live"              # offline
RL_TEST_MODELS_DIR=models RL_TEST_QDRANT_URL=http://localhost:6333 \
RL_TEST_PGVECTOR_DSN=postgresql://rl:rl@localhost:55433/rl \
RL_TEST_NEO4J_URL=bolt://localhost:7687 RL_TEST_JAEGER_URL=http://localhost:16686 \
python -m pytest tests/examples tests/live/test_example_models.py \
  tests/live/test_example_stores.py tests/live/test_example_jaeger.py
```
