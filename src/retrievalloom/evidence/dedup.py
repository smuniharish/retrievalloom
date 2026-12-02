"""Deduplication by scoped object identity."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pydantic import BaseModel

from retrievalloom.contracts.component import ComponentInfo, make_info
from retrievalloom.contracts.evidence import DeduplicatorABC, DedupResult
from retrievalloom.domain.retrieval import CandidateFlags

if TYPE_CHECKING:
    from collections.abc import Callable, Hashable, Iterable, Sequence

    from retrievalloom.domain.retrieval import Candidate


def unique[T](values: Iterable[T], key: Callable[[T], Hashable] | None = None) -> tuple[T, ...]:
    """Values in first-seen order without duplicates (by ``key`` or JSON value)."""
    seen: set[Hashable] = set()
    result: list[T] = []
    for value in values:
        marker = key(value) if key is not None else _value_key(value)
        if marker not in seen:
            seen.add(marker)
            result.append(value)
    return tuple(result)


def _value_key(value: Any) -> Hashable:
    if isinstance(value, BaseModel):
        return value.model_dump_json()
    return value


def merge_candidates(representative: Candidate, others: Sequence[Candidate]) -> Candidate:
    """Merge ``others`` into ``representative`` keeping every source, hit and judgement."""
    if not others:
        return representative
    group = (representative, *others)
    merged_ids = unique(
        object_id
        for candidate in group
        for object_id in (candidate.object_id, *candidate.merged_object_ids)
        if object_id != representative.object_id
    )
    return representative.model_copy(
        update={
            "merged_object_ids": tuple(sorted(merged_ids)),
            "sources": unique(source for candidate in group for source in candidate.sources),
            "hits": unique(hit for candidate in group for hit in candidate.hits),
            "nli": unique(judgement for candidate in group for judgement in candidate.nli),
            "flags": CandidateFlags(
                stale_version=any(candidate.flags.stale_version for candidate in group),
                partial_coverage=any(candidate.flags.partial_coverage for candidate in group),
            ),
            "text": representative.text
            if representative.text is not None
            else next((c.text for c in others if c.text is not None), None),
        }
    )


class IdentityDeduplicator(DeduplicatorABC):
    """Merge repeated references to the same scoped object, retaining sources and hits."""

    _INFO = make_info(component="deduplicator", implementation="identity", version="1")

    @property
    def info(self) -> ComponentInfo:
        """Component identity."""
        return self._INFO

    async def deduplicate(self, candidates: Sequence[Candidate]) -> DedupResult:
        """Merge duplicates, preserving the representative order."""
        groups: dict[tuple[str, str], list[Candidate]] = {}
        for candidate in candidates:
            groups.setdefault((candidate.scope.key, candidate.object_id), []).append(candidate)
        current: list[Candidate] = []
        absorbed: dict[str, list[str]] = {}
        for group in groups.values():
            head, rest = group[0], group[1:]
            current.append(merge_candidates(head, rest))
            for other in rest:
                if other.candidate_id != head.candidate_id:
                    absorbed.setdefault(head.candidate_id, []).append(other.candidate_id)
        merged = {key: tuple(unique(values)) for key, values in absorbed.items()}
        return DedupResult(kept=tuple(current), merged=merged)
