"""Public request objects: exactly one immutable, validated request per engine operation.

Scalar fields are strict: ``top_k="5"``, ``top_k=True`` or ``query=b"q"`` are rejected
instead of being coerced. Sequences may be passed as lists (stored as tuples) and
enums as their string values.
"""

from __future__ import annotations

from typing import Annotated

from pydantic import Field, Strict, model_validator

from retrievalloom.domain.base import FrozenModel, Identifier
from retrievalloom.domain.filters import FilterExpression
from retrievalloom.domain.inputs import DocumentInput, Scope
from retrievalloom.domain.records import Channel, DocumentState
from retrievalloom.domain.reports import LifecycleTaskRef
from retrievalloom.domain.retrieval import RetrievalExecutionConfig

_Id = Annotated[Identifier, Strict()]
_Text = Annotated[str, Strict()]
_DocumentIds = Annotated[tuple[_Id, ...], Field(min_length=1)]


class IngestionRequest(FrozenModel):
    """Ingest prepared ``documents`` into ``scope``."""

    documents: tuple[DocumentInput, ...] = Field(min_length=1)
    scope: Scope
    principal: _Id | None = None


class DeleteRequest(FrozenModel):
    """Hide documents from new retrievals; use ``PurgeRequest`` for erasure."""

    document_ids: _DocumentIds
    scope: Scope
    principal: _Id | None = None


class PurgeRequest(FrozenModel):
    """Physically erase documents and every metadata row about them."""

    document_ids: _DocumentIds
    scope: Scope
    principal: _Id | None = None


class RetrievalRequest(FrozenModel):
    """Retrieve evidence for ``query`` in ``scope``.

    ``top_k`` falls back to ``execution.top_k`` and then to the engine's
    ``RetrievalConfig.default_top_k``. ``request_id`` is generated when omitted.
    """

    query: _Text = Field(min_length=1)
    scope: Scope
    top_k: Annotated[int, Strict(), Field(ge=1)] | None = None
    filters: FilterExpression | None = None
    claims: tuple[_Text, ...] = ()
    principal: _Id | None = None
    execution: RetrievalExecutionConfig = Field(default_factory=RetrievalExecutionConfig)
    request_id: _Id | None = None

    @model_validator(mode="after")
    def _check_query(self) -> RetrievalRequest:
        if not self.query.strip():
            raise ValueError("query must not be blank")
        return self


class BackfillRequest(FrozenModel):
    """Queue indexing of every document the selected units do not cover yet.

    ``channels`` and ``methods`` narrow the selection; ``None`` selects every unit.
    """

    scope: Scope
    channels: tuple[Channel, ...] | None = Field(default=None, min_length=1)
    methods: tuple[_Text, ...] | None = Field(default=None, min_length=1)
    principal: _Id | None = None


class RebuildRequest(FrozenModel):
    """Queue a full rebuild (new generation, atomic switch) of a channel or one method."""

    scope: Scope
    channel: Channel
    method: _Text | None = Field(default=None, min_length=1)
    principal: _Id | None = None


class StatusRequest(FrozenModel):
    """Read documents, coverage, generations and lifecycle tasks of ``scope``."""

    scope: Scope
    principal: _Id | None = None


class ListDocumentIdsRequest(FrozenModel):
    """List stored document IDs, including tombstones unless ``state`` is set.

    Pass the previous page's ``next_after_id`` as ``after_id`` to continue
    within the same scope and state filter.
    """

    scope: Scope
    state: DocumentState | None = None
    after_id: _Id | None = None
    limit: Annotated[int, Strict(), Field(ge=1, le=1000)] = 100
    principal: _Id | None = None


class TaskWaitRequest(FrozenModel):
    """Wait until ``task`` is terminal, for at most ``timeout`` seconds (unbounded if ``None``)."""

    task: LifecycleTaskRef
    timeout: Annotated[float, Strict(), Field(gt=0, allow_inf_nan=False)] | None = None
    principal: _Id | None = None


class LifecycleRoundRequest(FrozenModel):
    """Run maintenance and indexing for exactly one scope."""

    scope: Scope
    principal: _Id | None = None


class GlobalLifecycleRoundRequest(FrozenModel):
    """Request a global round as an authenticated administrative principal."""

    principal: _Id


__all__ = [
    "BackfillRequest",
    "DeleteRequest",
    "GlobalLifecycleRoundRequest",
    "IngestionRequest",
    "LifecycleRoundRequest",
    "ListDocumentIdsRequest",
    "PurgeRequest",
    "RebuildRequest",
    "RetrievalRequest",
    "StatusRequest",
    "TaskWaitRequest",
]
