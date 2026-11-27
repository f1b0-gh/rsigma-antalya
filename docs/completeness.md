# Occurrence completeness and replay selection

Semantic alert comparison and processing completeness answer different questions.
A detector may correctly emit no alert for an evaluated occurrence. Conversely,
equal alert counts do not establish that every input reached every required stage.
The fixture completeness layer accounts for stable occurrence identities rather
than comparing aggregate counts.

`tests/pipeline-comparison/completeness.py` takes an explicit expected-occurrence
manifest, required stages, typed stage receipts, and an execution-contract version.
Every occurrence binds a source URI, the SHA-256 of the complete immutable source
object, and its zero-based source ordinal. Receipts retain occurrence, stage,
attempt, outcome, contract version, and evidence provenance. Verified receipts
require a proof reference and an evidence-kind label.

The outcomes are `verified`, `failed`, `unsupported`, `rejected`, and `unconfirmed`.
`all_accounted` requires terminal evidence for every expected occurrence at every
required stage. Known failures, rejections, and unsupported inputs are accounted
for but make `all_successful` false. Missing receipts, ambiguous attempts,
cancellation, unknown failures, and unconfirmed effects prevent a complete result.
An empty expected manifest is refused rather than reported as vacuously complete.

Exact duplicate receipts remain visible in the report and cannot cover another
missing identity. Different receipts for the same occurrence, stage, and attempt
are refused. Multiple attempts require an explicit active-attempt selection;
arrival order of receipt records does not select a winner. Selecting a successful
attempt cannot hide another attempt with an unconfirmed effect. The controller's
in-progress state transitions are separate from its final immutable receipt set.

Failures use the shared typed `FailureRecord`. Stage, occurrence, and attempt must
match their receipt. Cause records remain attached to serialized receipts; the
original exception chain remains available in the controller. Unknown errors
remain incomplete and require inspection. They are never converted to empty
successful output.

## Replay manifest

The `pipeline-replay/1` manifest contains each problem's occurrence ID, immutable
source reference, stage, execution-contract version, attempt, outcome, failure
code, effect state, and recovery action. Missing or unconfirmed stage evidence
requires `verify_existing_effect`; it does not authorize blind redelivery.
Rejections require `correct_input`, unsupported inputs require `upgrade`, and
unclassified failures require `stop`. A typed failure may recommend `retry` only
when its effect is not unconfirmed.

`verify_replay(manifest, expected, contract_version, source_loader,
required_stages=...)` validates the manifest against the caller's trusted expected
occurrences and execution contract, reads the referenced source objects, and
checks their complete SHA-256 values before returning any selections. It refuses
unknown IDs, changed ordinals, changed sources, unexpected stages, duplicate
selections, unknown failure codes, and unsafe retry instructions for unconfirmed
effects. Source read failures preserve their exception causes.

Returned selections are executable input to a source-format-aware replay
controller, not executed retries. The controller must extract the selected source
ordinal using the original format and obey the recovery action. Source hashes do
not authenticate an arbitrarily edited report; the expected manifest and contract
must come from trusted retained evidence. If evidence was archived and its
original URI is unavailable, restore the source or supply a loader that resolves
that URI to the archived bytes. Changing the expected digest to fit different
bytes is not recovery.

The local command verifies the entire retained problem list and its source bytes:

```sh
python3 tests/pipeline-comparison/replay.py \
  --coverage local/campaign/case/coverage.json \
  --manifest local/campaign/case/replay.json \
  --source-root local/campaign \
  --output local/campaign/case/verified-selection.json
```

The output must be new. Local source URIs must resolve beneath the explicit
evidence root, including through symlinks. The command refuses an incomplete
source inventory, a manifest that omits retained problems, or changed source
bytes. It writes a typed error report on verification failure. It does not send
events: its output retains each recovery action, and `redelivery_authorized`
remains false. Restore archived evidence at its original source paths before
using this local command. Production S3 resolution requires a separate loader.

## Fixture proof limits

The finite controller sends one event at a time to an isolated daemon. Its
processing counter can therefore establish evaluation of that scheduled item.
This inference is recorded as `isolated_process_counter`; it is not a production
per-occurrence durable acknowledgement. HTTP admission alone establishes neither
evaluation nor durable detector state, and absent alerts establish neither.

A completion-verified SQL query covers only delivered occurrences eligible for
that query's declared window. Periodic correlation queries can leave occurrences
outside every completed window, even when the expected alert comparisons pass.
Those occurrences remain missing at the SQL-evaluation stage until a verified
recovery evaluates them. Unwindowed detection queries and closed correlation
windows have separate coverage rules.

The comparison controller's default periodic mode performs a separate finite
recovery after preserving the original missing receipts. It validates the replay
selection against the original source bytes, then compares the physical SQL
deliveries with the entire admitted inventory, including retransmission counts.
It executes all four original event-time checkpoints against that frozen
inventory, checking independent expected positive and negative results. A second
inventory comparison must pass before recovery receipts become verified.
`initial-coverage.json`, `initial-replay.json`, both inventory captures and
`recovery.json` retain the evidence. `--literal-periodic` disables this recovery
to reproduce the original six gaps. The standalone `replay.py` command remains
a selector; it does not execute these queries.

The window-boundary controller uses the same checks for its expired late input,
with three original checkpoints (`0,10,11`) and three delivered observations.
The fourth normalized observation stays excluded from the declared selection.
`--literal-windows` retains the original gap without recovery.

This recovery accepts only missing SQL-read receipts for these declared finite
fixtures. It refuses uncertain writes or ingestion, changes to source or stored
events, incomplete query results and semantic mismatches. It does not rewrite
timestamps, redeliver inputs or publish alerts. The two inventory captures rely
on the fixture's isolated writer; they are not a concurrent-source snapshot
protocol. The additional three or four queries and two inventory reads per
recovered case are recovery cost.

The layer is a fixture reconciler and replay selector. It is not a durable
production coordinator, an exactly-once output protocol, or proof that source
acknowledgement, detector checkpointing, and alert publication commit atomically.

## Controller integration

`audit.CaseAudit` constructs expected IDs as `<source-sha256>:<ordinal>` before
invoking the normalizer. The normalizer's verified per-record ordinal, occurrence,
and outcome records bind its projected detector IDs back to those raw source IDs.
Rejected and unsupported records retain their own typed failures; a later
fixture-wide refusal does not erase already established per-record outcomes.

The adapter requires normalization, daemon evaluation, SQL ingestion, and SQL
evaluation. It deliberately makes no per-input alert-publication claim. Cases
that deliver only a selected subset of normalized observations declare that
selection and the excluded source ordinals explicitly.

`begin` records the scheduled attempt as unconfirmed before its side effect.
`verified` or `failed` updates that attempt's current observation, while a separate
transition history retains both records. Reconciliation consumes the current
receipt per attempt, preserving earlier attempts independently. A terminal receipt
cannot be rewritten with contradictory evidence. The latest scheduled attempt is
selected explicitly; unresolved effects from other attempts remain problems.

Each update writes `coverage.json` and `replay.json` through temporary files and
atomic replacement. These are local fixture evidence files, not a transactional
production error journal; the two files are not committed together and this layer
does not claim power-loss durability. Preparation failures before a source
manifest exists are reported as object-level failures with `manifest_ready=false`,
never as proof of an empty complete inventory.
