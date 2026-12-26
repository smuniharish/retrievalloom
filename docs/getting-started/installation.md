# Installation

Install RetrievalLoom with one command and start searching right away: the base
package runs a complete engine with no model, server or network access.
RetrievalLoom supports Python 3.12, 3.13 and 3.14.

=== "pip"

    ```bash
    pip install retrievalloom
    ```

=== "uv"

    ```bash
    uv add retrievalloom
    ```

## Add optional features

Install an extra only when you need the feature it adds:

| Extra | Adds | Install |
| --- | --- | --- |
| `graph` | Knowledge-graph search (the graph channel), stored in [LadybugDB](https://pypi.org/project/ladybug/) | `pip install "retrievalloom[graph]"` |
| `structure` | Section-tree search (the structure channel), with [TreeSearch](https://pypi.org/project/pytreesearch/) | `pip install "retrievalloom[structure]"` |
| `postgres` | The [PostgreSQL metadata store](../guide/how-to/durable-storage.md#postgresql-metadata), on [asyncpg](https://pypi.org/project/asyncpg/), shared by engines on several hosts | `pip install "retrievalloom[postgres]"` |
| `testing` | The pytest [contract kits](../api/testing.md) that test your own components | `pip install "retrievalloom[testing]"` |
| `all` | `graph`, `structure` and `postgres` | `pip install "retrievalloom[all]"` |

!!! warning "LadybugDB on Windows"

    The graph extra uses LadybugDB's native Windows extension, which needs OpenSSL 3
    DLLs. Use a uv-managed Python (`uv python install`), whose `ssl` module loads
    DLLs with the names LadybugDB expects. If another Python build reports
    `DLL load failed while importing _lbug`, switch to a uv-managed interpreter or
    make the matching OpenSSL DLLs (`libssl-3-x64.dll` and `libcrypto-3-x64.dll` on
    x64) available to the DLL loader. See
    [LadybugDB/ladybug#775](https://github.com/LadybugDB/ladybug/issues/775).

## What the base install includes

The base package installs everything the default engine uses, so no extra is
needed for keyword, typo-tolerant, BM25 or semantic search:

| Dependency | Used for |
| --- | --- |
| `aiosqlite`, `sqlalchemy[asyncio]`, `alembic` | The SQLite metadata store and its migrations |
| `ahocorasick-rs` | The keyword method |
| `rapidfuzz` | The fuzzy method |
| `bm25s` | The sparse (BM25) method |
| `qdrant-client` | The dense method's vector store (in memory, on disk, server or cloud) |
| `ranknexus` | Rank fusion |
| `flashrank` | The default reranker. Its model is never downloaded implicitly; without it, results keep their fused order. |
| `refresh-engine` | Scheduling of background index work |
| `resourcera` | Admission control for offloaded work |
| `agxai` | The optional agxai audit-trail recorder |
| `pydantic`, `numpy`, `structlog` | Models, vectors and logging |

No embedding model is installed. Semantic (dense) search starts when you pass
your own [embedding model](../guide/how-to/embedding-model.md).

## See log output

RetrievalLoom is silent by default and never changes your logging setup. It
logs through [structlog](https://www.structlog.org/) under `retrievalloom.*`
logger names.

- If your application has configured structlog, events go through your
  structlog configuration.
- Otherwise events are rendered as `key=value` text into the standard library
  `retrievalloom.*` loggers. The `retrievalloom` logger has a `NullHandler`, so
  nothing is printed until you add handlers or a level.

To see warnings and errors with the standard library:

```python
import logging

logging.basicConfig(level=logging.WARNING)
```

Use `logging.getLogger("retrievalloom").setLevel(logging.INFO)` for more
detail.

Document text and queries stay out of the logs unless you set
`log_content=True` on `EngineConfig`.

## Let your coding agent do it

The [RetrievalLoom Agent Skills](../agent-skills/index.md) teach coding agents
such as Claude Code, Codex, Cursor and GitHub Copilot to install RetrievalLoom,
wire it into an application, and extend it with your own components.

## Verify the installation

```bash
python -c "import retrievalloom; print(retrievalloom.__version__)"
```

## Next steps

Run your first search in the [Quickstart](quickstart.md).
