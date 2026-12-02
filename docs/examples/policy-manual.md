# Policy manual

Policies, manuals and contracts are long and hierarchical. An answer lives in one section,
and readers trust it more when they see the section path, for example
"Travel and Expense Policy > Expenses > Submitting receipts". The example searches a travel
and expense policy alongside two short documents: an intranet FAQ that copied a policy
paragraph, and a finance news item.

## How it works

- **Structure.** The application passes the manual's outline as a `StructureRepresentation`
  of `StructureNodeInput` sections (`data/travel_policy.json`). The structure channel
  (TreeSearch) ranks sections by title and text and reports the section path.
- **Index channel.** The index channel searches the same corpus lexically, and the two
  channels are fused.
- **Deduplication.** Independent documents remain separate even when their text is similar.
- **`DocumentDiversityConsolidator`** (a custom `EvidenceConsolidatorABC`) caps how many
  items one document contributes (2 here), so the manual cannot crowd out other sources.
- **`StemmingTokenizer`** makes `receipts`/`receipt` and `submitting`/`submit` match.

A custom `StructureEngineABC` is not included. The default TreeSearch engine already
handles any outline the application supplies. A replacement is worth writing only when
the structure lives elsewhere, for example in a document store with its own section
search.

## Requirements

The `structure` extra: `pip install "retrievalloom[structure]"`.

## Run

```bash
python examples/policy_manual.py
```

## Source

<!-- fmt: off -->
```python title="examples/policy_manual.py"
--8<-- "examples/policy_manual.py"
```
<!-- fmt: on -->

No result holds more than two items from the manual.
