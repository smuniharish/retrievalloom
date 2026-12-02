"""Scoped object-identity deduplication."""

from __future__ import annotations

from retrievalloom.domain.hashing import stable_id
from retrievalloom.domain.records import Channel
from retrievalloom.domain.retrieval import CandidateFlags, MethodRef, NLILabel
from retrievalloom.evidence.dedup import IdentityDeduplicator, merge_candidates, unique
from tests.unit.evidence.helpers import OTHER_SCOPE, candidate, hit, judgement, source


def test_unique_keeps_first_seen_order() -> None:
    assert unique([3, 1, 3, 2, 1]) == (3, 1, 2)
    assert unique(["a", "B", "b"], key=str.lower) == ("a", "B")
    first, second = source("x"), source("x")
    assert first is not second
    assert unique([first, second, source("y")]) == (first, source("y"))


def test_merge_without_others_returns_representative() -> None:
    a = candidate("a")
    assert merge_candidates(a, []) is a


async def test_identity_stage_merges_hits_and_judgements() -> None:
    first = candidate("a", nli=[judgement(NLILabel.ENTAILMENT)])
    second = first.model_copy(
        update={
            "candidate_id": stable_id("cand", "a-dense"),
            "hits": (hit("a", method="dense"),),
            "nli": (judgement(NLILabel.ENTAILMENT), judgement(NLILabel.NEUTRAL, "h2")),
        }
    )
    result = await IdentityDeduplicator().deduplicate([first, second])
    (kept,) = result.kept
    assert kept.candidate_id == first.candidate_id
    assert kept.merged_object_ids == ()
    assert kept.hits == (*first.hits, *second.hits)
    assert kept.sources == first.sources
    assert [j.label for j in kept.nli] == [NLILabel.ENTAILMENT, NLILabel.NEUTRAL]
    assert result.merged == {first.candidate_id: (second.candidate_id,)}


async def test_equal_content_keeps_documents_versions_and_spans_distinct() -> None:
    first = candidate("a", content="same", document="doc", version=1, span=(0, 4))
    other_document = candidate("b", content="same", document="other", span=(0, 4))
    other_version = candidate("c", content="same", document="doc", version=2, span=(0, 4))
    other_span = candidate("d", content="same", document="doc", version=1, span=(5, 9))
    result = await IdentityDeduplicator().deduplicate(
        [first, other_document, other_version, other_span]
    )
    assert result.kept == (first, other_document, other_version, other_span)
    assert result.merged == {}


async def test_same_object_merges_channel_hits_and_all_source_spans() -> None:
    first = candidate("a", span=(0, 4), flags=CandidateFlags(stale_version=True))
    second = first.model_copy(
        update={
            "candidate_id": stable_id("cand", "graph"),
            "sources": (source("a", span=(5, 9)),),
            "hits": (
                hit("a").model_copy(
                    update={"method": MethodRef(channel=Channel.GRAPH, method="graph")}
                ),
            ),
            "flags": CandidateFlags(partial_coverage=True),
        }
    )
    result = await IdentityDeduplicator().deduplicate([first, second])
    assert len(result.kept) == 1
    kept = result.kept[0]
    assert kept.sources == (*first.sources, *second.sources)
    assert kept.hits == (*first.hits, *second.hits)
    assert kept.channels == {Channel.INDEX, Channel.GRAPH}
    assert kept.flags == CandidateFlags(stale_version=True, partial_coverage=True)
    assert result.merged == {first.candidate_id: (second.candidate_id,)}


async def test_never_merges_across_scopes() -> None:
    mine = candidate("a", content="same")
    theirs = candidate("a", content="same", scope=OTHER_SCOPE)
    result = await IdentityDeduplicator().deduplicate([mine, theirs])
    assert result.kept == (mine, theirs)


async def test_repeated_candidate_is_not_reported_as_absorbed() -> None:
    a = candidate("a")
    result = await IdentityDeduplicator().deduplicate([a, a])
    assert result.kept == (a,)
    assert result.merged == {}
