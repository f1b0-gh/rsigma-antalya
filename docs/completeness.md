# Occurrence completeness and replay selection

The [comparison fixture](../tests/pipeline-comparison/README.md) accounts for
each input at normalization, daemon evaluation, SQL ingestion and SQL
evaluation. A valid negative detection still needs an evaluation receipt.

`CaseAudit` identifies each expected raw occurrence as
`<source-sha256>:<zero-based ordinal>` before normalization. A source reference
includes the URI and digest of the complete immutable object. Normalizr's
verified ordinal/outcome records bind projected detector IDs to these raw
identities. When a case selects a subset, the controller declares the excluded
ordinals. A failure before the inventory exists records `manifest_ready=false`.

The reconciler checks stage, occurrence, attempt, contract version, outcome and
evidence provenance. A verified receipt requires a proof reference and evidence
kind. Failed receipts retain typed causes and must identify the same stage,
occurrence and attempt.

| Report state | Meaning |
|---|---|
| `all_accounted` | Every expected occurrence has terminal evidence at every required stage. Known failures, rejections and unsupported inputs count as accounted. |
| `all_successful` | Every required outcome is verified. |
| Incomplete | Missing receipts, ambiguous attempts, unconfirmed effects, cancellations and unclassified failures need investigation. An empty expected manifest is refused. |

## Replay manifest

`pipeline-replay/1` retains the occurrence, immutable source, stage, execution
contract, attempt, outcome, failure code, effect state and recovery action for
each problem. Missing or unconfirmed evidence requires `verify_existing_effect`.
Rejections require `correct_input`, unsupported records require `upgrade` and
unclassified failures require `stop`. A `retry` requires a typed failure with a
known effect state.

```sh
python3 tests/pipeline-comparison/replay.py \
  --coverage local/campaign/case/coverage.json \
  --manifest local/campaign/case/replay.json \
  --source-root local/campaign \
  --output local/campaign/case/verified-selection.json
```

Supply trusted coverage and a new output path. The CLI requires the entire
retained problem list. Local file URIs must resolve under the specified source
root, including through symlinks. Restore archived evidence at those paths.
For other storage, the `verify_replay` API takes a caller-provided source loader.

Verification checks each selection against the expected IDs, ordinals, stages,
contract and allowed recovery actions, then hashes the selected source objects
before returning any items. Duplicate selections and changed bytes fail. On
failure the CLI records a typed error. On success it returns the selected
ordinals and recovery actions with `redelivery_authorized=false`.

## Fixture proof limits

The isolated daemon receives one event at a time. A processing-counter increment
provides `isolated_process_counter` evidence for that delivery. HTTP admission
alone only establishes enqueue. A completed SQL query covers delivered
occurrences eligible for its window.

In periodic mode the fixture preserves six original completeness gaps in
`initial-coverage.json` and `initial-replay.json`. It verifies the replay
selection and the complete physical delivery inventory, including duplicates,
before and after re-running four original event-time checkpoints. Independent
positive and negative expectations must agree before recovery receipts become
verified. `--literal-periodic` keeps the gaps. The expired late-input case uses
the same procedure with three checkpoints and three admitted observations.
`--literal-windows` keeps its original gap.

Recovery issues only missing SQL reads in these finite fixtures. It requires an
isolated writer and unchanged source and stored rows. Uncertain ingestion,
incomplete results and semantic mismatches fail recovery. Each recovered case
costs two inventory reads plus three or four checkpoint queries. The checks
provide no concurrent snapshot or durable publication guarantee.

## Controller integration

`begin` records an unconfirmed attempt before a side effect. Its verified or
failed update creates a transition in the history. Reconciliation consumes
the current receipt for each attempt. Exact duplicates remain visible.
Contradictory terminal receipts for one occurrence, stage and attempt are
refused. Multiple attempts require an explicit active attempt. Unconfirmed
effects on other attempts remain visible even after a successful retry.

Each update replaces `coverage.json` and `replay.json` separately through
temporary files. The pair has no atomic commit or power-loss guarantee.
Production checkpointing, durable receipts and alert publication belong to
the [execution host](execution-contract.md).
