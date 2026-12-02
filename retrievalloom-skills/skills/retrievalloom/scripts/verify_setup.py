"""Check that RetrievalLoom is installed and works in this Python environment.

Runs offline, never downloads a model, and changes nothing outside memory. Every
version constraint comes from the installed retrievalloom package metadata, so
this script never disagrees with pyproject.toml. Prints one line per check:

    PASS  the check succeeded
    WARN  it works, but degraded (for example the reranker model is missing)
    FAIL  it does not work
    INFO  an optional extra or probe was not requested

    python scripts/verify_setup.py                         # core; extras reported
    python scripts/verify_setup.py --require postgres      # fail when an extra is missing
    python scripts/verify_setup.py --model-dir models      # where the FlashRank model lives
    python scripts/verify_setup.py --require-reranker      # a missing model is a failure
    python scripts/verify_setup.py --config engine.json    # validate an EngineConfig file
    python scripts/verify_setup.py --strict                # warnings fail too
    python scripts/verify_setup.py --json                  # one JSON object on stdout

Optional services are probed only when their environment variables are set:

    RETRIEVALLOOM_DSN            PostgreSQL DSN; connects and runs SELECT 1 (postgres extra)
    RETRIEVALLOOM_QDRANT_URL     Qdrant server URL; lists collections
    RETRIEVALLOOM_QDRANT_API_KEY optional Qdrant API key

Needs the `packaging` distribution (installed with retrievalloom's dependencies).

Exit codes: 0 nothing failed (warnings allowed unless --strict), 1 otherwise.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import json
import os
import platform
import sys
from functools import partial
from importlib import metadata
from pathlib import Path
from typing import TYPE_CHECKING, Any

from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name

from retrievalloom import (
    DeleteRequest,
    EngineConfig,
    EngineSetup,
    IngestionRequest,
    PurgeRequest,
    RetrievalRequest,
    StatusRequest,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

# Belt and braces: nothing below loads a model, and no library may fetch one.
os.environ.setdefault("HF_HUB_OFFLINE", "1")
os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")

PACKAGE = "retrievalloom"

failures: list[str] = []
warnings: list[str] = []
results: list[dict[str, str]] = []
as_json = False


def emit(status: str, message: str) -> None:
    results.append({"status": status, "message": message})
    if not as_json:
        print(f"{status}  {message}")


def report(passed: bool, message: str) -> bool:
    emit("PASS" if passed else "FAIL", message)
    if not passed:
        failures.append(message)
    return passed


def warn(message: str) -> None:
    emit("WARN", message)
    warnings.append(message)


def installed(distribution: str) -> str | None:
    try:
        return metadata.version(distribution)
    except metadata.PackageNotFoundError:
        return None


def requirements() -> tuple[list[Requirement], dict[str, list[Requirement]]]:
    """Core requirements and each extra's requirements, from the installed metadata.

    A self-referencing extra such as ``all = retrievalloom[graph,structure,postgres]``
    expands to the requirements of the extras it names.
    """
    parsed = [Requirement(text) for text in metadata.requires(PACKAGE) or ()]
    core = [r for r in parsed if r.marker is None]
    extras: dict[str, list[Requirement]] = {}
    for extra in metadata.metadata(PACKAGE).get_all("Provides-Extra") or ():
        extras[extra] = [
            r for r in parsed if r.marker is not None and r.marker.evaluate({"extra": extra})
        ]
    for extra, members in extras.items():
        expanded: list[Requirement] = []
        for member in members:
            if canonicalize_name(member.name) == PACKAGE:
                expanded.extend(r for name in sorted(member.extras) for r in extras[name])
            else:
                expanded.append(member)
        extras[extra] = expanded
    return core, extras


def satisfied(requirement: Requirement) -> tuple[bool, str]:
    found = installed(requirement.name)
    wanted = str(requirement.specifier) or "any version"
    if found is None:
        return False, f"{requirement.name} is not installed ({wanted} required)"
    ok = requirement.specifier.contains(found, prereleases=True)
    return ok, f"{requirement.name} {found} ({wanted} required)"


def modules_of(distribution: str) -> list[str]:
    """Top-level import names the installed distribution provides."""
    wanted = canonicalize_name(distribution)
    return sorted(
        module
        for module, owners in metadata.packages_distributions().items()
        if any(canonicalize_name(owner) == wanted for owner in owners)
        and module.isidentifier()
        and not module.startswith("_")
    )


def importable(distribution: str) -> str:
    """An empty string when every top-level module imports, else the error."""
    for module in modules_of(distribution):
        try:
            importlib.import_module(module)
        except Exception as error:  # a broken wheel, for example missing DLLs
            return f"; import {module} failed: {type(error).__name__}: {error}"
    return ""


def check_environment(required_extras: set[str]) -> bool:
    version = installed(PACKAGE)
    if version is None:
        return report(False, f"{PACKAGE} is not installed: pip install {PACKAGE}")
    supported = SpecifierSet(metadata.metadata(PACKAGE)["Requires-Python"] or "")
    python = platform.python_version()
    report(supported.contains(python, prereleases=True), f"Python {python} ({supported} required)")
    report(True, f"{PACKAGE} {version}")
    core, extras = requirements()
    for requirement in core:
        ok, message = satisfied(requirement)
        if ok:
            detail = importable(requirement.name)
            ok, message = not detail, message + detail
        report(ok, message)
    unknown = required_extras - extras.keys()
    for extra in sorted(unknown):
        report(False, f"extra '{extra}' does not exist (known: {', '.join(sorted(extras))})")
    for extra, members in extras.items():
        check_extra(extra, members, required=extra in required_extras)
    return not failures


def check_extra(extra: str, members: list[Requirement], *, required: bool) -> None:
    hint = f'pip install "{PACKAGE}[{extra}]"'
    if all(installed(r.name) is None for r in members):
        if required:
            report(False, f"extra '{extra}' is not installed: {hint}")
        else:
            emit("INFO", f"extra '{extra}' not installed ({hint} to enable it)")
        return
    for requirement in members:
        ok, message = satisfied(requirement)
        if ok:
            detail = importable(requirement.name)
            ok, message = not detail, message + detail
        if ok or required:
            report(ok, f"extra '{extra}': {message}")
        else:
            warn(f"extra '{extra}' is partly installed and unusable: {message}; {hint}")


def check_config(path: Path) -> EngineConfig | None:
    try:
        config = EngineConfig.model_validate_json(path.read_text(encoding="utf-8"))
    except Exception as error:
        report(False, f"config {path}: {type(error).__name__}: {error}")
        return None
    report(True, f"config {path} is a valid EngineConfig")
    return config


def check_reranker_model(model_dir: Path | None, *, required: bool) -> None:
    from retrievalloom.evidence.rerank import FlashRankReranker

    directory = model_dir or Path.home() / ".cache" / "retrievalloom" / "models"
    path = FlashRankReranker(directory).model_path
    if path.is_file():
        report(True, f"FlashRank model found at {path}; the default reranker will load")
        return
    message = (
        f"FlashRank model not found at {path}; the default reranker is dropped at "
        "startup and results keep the fused order (see references/rerank-and-nli.md)"
    )
    if required:
        report(False, message)
    else:
        warn(message)


async def check_engine() -> None:
    from retrievalloom import (
        DocumentInput,
        Eq,
        LifecycleConfig,
        RerankingConfig,
        ResultStatus,
        RetrievalConfig,
        Scope,
        TextRepresentation,
        create_retrieval_engine,
    )

    acme, globex = Scope(tenant_id="acme"), Scope(tenant_id="globex")

    def document(doc_id: str, text: str, lang: str) -> DocumentInput:
        # The default keyword dictionary reads canonical terms from the "keywords" field.
        return DocumentInput(
            id=doc_id,
            metadata={"lang": lang, "keywords": ["asyncio"] if "asyncio" in text else []},
            representations=(TextRepresentation(text=text),),
        )

    engine = create_retrieval_engine(
        EngineSetup(
            config=EngineConfig(
                retrieval=RetrievalConfig(reranking=RerankingConfig(enabled=False)),
                lifecycle=LifecycleConfig(background=False),
            )
        )
    )
    async with engine:
        ingested = await engine.ingest(
            IngestionRequest(
                documents=[
                    document("loop", "The asyncio event loop runs coroutines.", "en"),
                    document("bm25", "BM25 ranks documents by term frequency.", "en"),
                    document("schleife", "Die asyncio Ereignisschleife plant Koroutinen.", "de"),
                ],
                scope=acme,
            )
        )
        await engine.ingest(
            IngestionRequest(
                documents=[document("other", "asyncio event loop internals", "en")], scope=globex
            )
        )
        report(
            not ingested.failed and not ingested.warnings,
            f"ingest: {sorted((k.value, v) for k, v in ingested.outcomes.items())}",
        )

        result = await engine.retrieve(RetrievalRequest(query="asyncio event loop", scope=acme))
        found = [item.sources[0].document_id for item in result.evidence]
        methods = sorted(
            {hit.method.key for item in result.evidence for hit in item.provenance.hits}
        )
        report(
            result.status is not ResultStatus.EMPTY and found[:1] == ["loop"],
            f"retrieve: status={result.status.value}, evidence={found}, methods={methods}",
        )
        for warning in result.warnings:
            where = warning.method or "engine"
            warn(f"retrieve degraded: {where}: {warning.code.value}: {warning.message}")
        report("other" not in found, "scope isolation: another tenant's document is not visible")

        german = await engine.retrieve(
            RetrievalRequest(query="asyncio", scope=acme, filters=Eq(field="lang", value="de"))
        )
        german_ids = [item.sources[0].document_id for item in german.evidence]
        report(german_ids == ["schleife"], f"metadata filter lang=de: {german_ids}")

        deleted = await engine.delete(DeleteRequest(document_ids=["loop"], scope=acme))
        after = await engine.retrieve(RetrievalRequest(query="asyncio event loop", scope=acme))
        after_ids = [item.sources[0].document_id for item in after.evidence]
        report(
            deleted.deleted == ("loop",) and "loop" not in after_ids,
            f"delete hides the document: {after_ids}",
        )
        purged = await engine.purge(PurgeRequest(document_ids=["loop", "missing"], scope=acme))
        status = await engine.status(StatusRequest(scope=acme))
        report(
            purged.purged == ("loop",)
            and purged.not_found == ("missing",)
            and status.documents_active == 2,
            f"purge erases it: purged={list(purged.purged)}, active={status.documents_active}",
        )
        health = await engine.health()
        if health.status.value == "healthy":
            report(True, "engine health: healthy")
        elif health.status.value == "degraded":
            warn(f"engine health: degraded: {health.model_dump(mode='json')}")
        else:
            report(False, f"engine health: {health.model_dump(mode='json')}")


async def check_postgres(dsn: str) -> None:
    import asyncpg

    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        value = await connection.fetchval("SELECT 1")
        server = connection.get_server_version()
    finally:
        await connection.close()
    # Since PostgreSQL 10 the second number of "16.4" is what asyncpg calls micro.
    release = f"{server.major}.{server.micro if server.major >= 10 else server.minor}"
    report(value == 1, f"PostgreSQL reachable (server {release})")


async def check_qdrant(url: str) -> None:
    from qdrant_client import AsyncQdrantClient

    client = AsyncQdrantClient(url=url, api_key=os.environ.get("RETRIEVALLOOM_QDRANT_API_KEY"))
    try:
        collections = await client.get_collections()
    finally:
        await client.close()
    report(True, f"Qdrant reachable at {url} ({len(collections.collections)} collections)")


def main() -> int:
    global as_json
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--require",
        action="append",
        default=[],
        metavar="EXTRA",
        help="Fail when this extra is missing (repeatable).",
    )
    parser.add_argument(
        "--model-dir",
        type=Path,
        default=None,
        help="RerankingConfig.model_dir to look in (default ~/.cache/retrievalloom/models).",
    )
    parser.add_argument(
        "--require-reranker",
        action="store_true",
        help="Fail, instead of warn, when the FlashRank model is missing.",
    )
    parser.add_argument(
        "--config", type=Path, default=None, help="Validate this EngineConfig JSON file."
    )
    parser.add_argument("--strict", action="store_true", help="Fail when any check warns.")
    parser.add_argument("--json", action="store_true", help="Print one JSON object to stdout.")
    arguments = parser.parse_args()
    as_json = arguments.json
    if check_environment(set(arguments.require)):
        if arguments.config is not None:
            check_config(arguments.config)
        check_reranker_model(arguments.model_dir, required=arguments.require_reranker)
        checks: list[Callable[[], Coroutine[Any, Any, None]]] = [check_engine]
        dsn = os.environ.get("RETRIEVALLOOM_DSN")
        if dsn:
            checks.append(partial(check_postgres, dsn))
        else:
            emit("INFO", "PostgreSQL probe skipped (set RETRIEVALLOOM_DSN to run it)")
        url = os.environ.get("RETRIEVALLOOM_QDRANT_URL")
        if url:
            checks.append(partial(check_qdrant, url))
        else:
            emit("INFO", "Qdrant probe skipped (set RETRIEVALLOOM_QDRANT_URL to run it)")
        for check in checks:
            name = getattr(check, "func", check).__name__
            try:
                asyncio.run(check())
            except Exception as error:  # report every failing check, then the summary
                report(False, f"{name}: {type(error).__name__}: {error}")
    ok = not failures and not (arguments.strict and warnings)
    if failures:
        summary = f"{len(failures)} check(s) failed."
    elif warnings:
        summary = f"Usable but degraded: {len(warnings)} warning(s)."
    else:
        summary = "All checks passed."
    if as_json:
        payload = {"ok": ok, "degraded": bool(warnings), "summary": summary, "checks": results}
        print(json.dumps(payload, indent=2))
    else:
        print(summary)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
