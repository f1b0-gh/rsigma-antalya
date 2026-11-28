# Streaming daemon and Antalya comparison

This finite campaign tests the interfaces beyond the SQL correctness matrix:
hash-bound public Windows XML → explicit fixture JSON adapter → actual Normalizr → nested accepted JSON → actual
RSigma HTTP/SQLite and completion-verified Antalya queries. Three scenarios
(detection with a negative control, transient count, ordered correlation) run
with nominal delivery, delayed arrival, and graceful restart plus retransmission.
Each runs in paired and periodic query modes: **18 cases**.

## Run

Use Python 3.10+, Docker, the pinned upstream checkout and the runner dependencies
from the [runner guide](../../rsigma-antalya-runner/README.md). Supply an explicit
Normalizr binary producing the aligned event, mapping and schema profiles
`normalizr.event/4`, `windows-zeek/4` and `normalizr.windows-zeek/4`, with
JSONL output, compact evidence and `normalizr.raw/2` receipts. Historical aligned
v3 profiles support expanded outcomes or compact journals with `normalizr.raw/1`.
Each profile requires its matching producer verifier. Build both local drivers:

```sh
cargo build --locked --manifest-path local/upstream/rsigma/Cargo.toml \
  -p rsigma --no-default-features --features daemon
cargo build --locked --manifest-path rsigma-antalya-runner/Cargo.toml \
  --example pipeline_query
python3 -m unittest discover -s tests/pipeline-comparison -p 'test_*.py'
python3 ../antalya-rs/scripts/fixture.py \
  python3 tests/pipeline-comparison/run.py \
  --normalizr /absolute/path/to/normalizr \
  --rsigma local/upstream/rsigma/target/debug/rsigma \
  --query rsigma-antalya-runner/target/debug/examples/pipeline_query \
  --output local/pipeline-comparison/run-001
```

The output directory must be new. The sibling fixture comes from the runner's
verified dependency bundle. It owns a digest-pinned Antalya container and an
internal Docker network, supplies ephemeral bearer credentials through the
environment, and removes its services on exit. The campaign only accepts its
private IPv4 HTTP endpoint and container naming contract. This is a disposable
test boundary, not production endpoint authorization. Never supply production
credentials. Neither tokens nor the fixture's environment are written to reports.

Run the Python contracts and Rust driver tests locally. The live campaign is an
explicit qualification requiring the externally built Normalizr binary; it does
not substitute precomputed normalized output. This repository has no GitHub
Actions CI workflows.

The additional Normalizr-only boundary campaign needs no Antalya service:

```sh
python3 tests/pipeline-comparison/normalization_cases.py \
  --normalizr /absolute/path/to/normalizr \
  --output local/pipeline-comparison/normalization-001
```

It checks mixed accepted/rejected/unsupported outcomes, distinct occurrences
with identical payloads, and unsupported-only input. A nanosecond timestamp is
preserved by Normalizr and explicitly refused by the whole-second comparison
profile. Its three expected typed refusals are separate from engine failures.

## What is compared

The included three public observations have source hashes and original indices
in `fixtures/provenance.json`. Scenario derivatives change the System timestamp
and repeat selected records; each derivation is retained separately. Private
labels never enter either engine. The normalizer verifies committed objects;
the controller additionally checks profile versions, artifact hashes and counts.
The explicit fixture adapter preserves System attributes and ordered EventData
values in Windows JSON. Its transport record ID and timestamp derive from the
fixture's EventRecordID and SystemTime; this does not qualify a binary EVTX decoder.
Normalizr receives JSON only. Its real verifier checks the committed artifacts;
the controller independently binds source, accepted payloads, all outcomes and
layout to their receipt and checks ordered payload/outcome agreement.
For compact evidence, accepted outcomes reference sequential `payload_row`
positions and canonical payload SHA-256 values. The controller verifies these
bindings and reconstructs `object_id:ordinal` identities without changing the
payload. Rejected and unsupported outcomes keep their original positions.
The `.raw` receipt and `.sources` blob are required shared dependencies: retain
them alongside the normalized object directories. Their source identity, size
and content digest must agree with the normalized receipt. Unknown evidence
versions, mixed representations and reused or unreferenced payload rows fail
qualification. Raw decoding and schema validation still run in the real
Normalizer verifier; this reader does not implement normalization.

Both engines receive the complete accepted nested payload, with reserved
`event_id` and `timestamp` transport fields added explicitly. Collisions are refused.
Rules read canonical dotted paths directly, including
`ecspect.target.sysmon_process_access.target_executable`; no flat field aliases or
path rewriting are applied downstream. Identity is the normalizer's object/ordinal
occurrence, including across retransmission. Missing required fields, nontextual
selected values and subsecond clocks fail this deliberately narrow whole-second
profile. Rejected and unsupported outcomes remain separate from accepted payloads.

The identical Sigma rule text is supplied to both engines. SQL is generated by
the maintained ClickHouse backend and executed through the runner's verified
completion path. Detection selects physical columns: directly projecting a
JSON `Dynamic` expression is not supported by the pinned server's Arrow output.
Raw generated SQL and responses are retained for diagnosis. The negative target
and anchored path regex exercise Windows `/` paths without modifying rules in
the harness.

HTTP acknowledgement is queue admission. A processing counter is the evaluation
barrier; graceful shutdown drains outputs before trace comparison. Every SQL
insert completes before the associated query. A raw delivery table retains
retransmissions, while its `SELECT DISTINCT` view explicitly implements exact
source-identity replay for SQL. The daemon retains repeated deliveries. This
policy difference is asserted, not hidden by deduplicating result rows.

Literal expectations specify daemon alert history and SQL snapshots separately.
Comparison preserves multiplicity, identities, group values and contributing
event timestamps. Paired mode queries at every delivery; periodic mode queries
only at designated checkpoints. A transient correlation can therefore appear
in daemon history while every periodic SQL snapshot is empty. Detection
snapshots accumulate matches while the daemon emits once per delivery. These
are deliberately different outputs, not an assertion of identical history.

## Evidence and limits

`report.json` records case outcomes, checkpoint comparisons, executable hashes,
the upstream lock hash, query timings and admission-to-processing timings.
Per-case directories retain inputs, receipts, projections, generated SQL,
outputs and daemon logs. Failures return nonzero and leave evidence; unavailable
services never count as passing empty comparisons. Graceful restart uses the
same SQLite state file. This campaign does not claim arbitrary crash recovery;
see the separate [Promise recovery experiment](../../experimental/promise-recovery/README.md).

Delivery is accelerated and event clocks are offset into the near future.
Snapshot restore itself does not expire state by wall clock; the boundary
campaign separately qualifies historical restore. This isolates the listed semantic
cases; it does not reproduce a production polling interval or establish
throughput, event-to-alert latency, CPU/RSS/I/O capacity, or retention behavior.
No binary EVTX adapter, NATS, OTLP, rule tuning, enrichment, or hot-reload tests
are included. Keep reports needed for review and remove disposable working
objects after qualification.

## Explicit execution profile and window boundaries

Each case in report version `pipeline-comparison/5` includes the rule hash and
versioned `rsigma-comparison/2` contract. A delivery ledger rejects conflicting
payloads for one occurrence ID before either path and records exact retries,
lateness and eligibility for ordered-window comparison. See the
[execution contract](../../docs/execution-contract.md) for identity scope,
closed window boundaries, late arrivals and separate acknowledgement meanings.

Run the additional three boundary cases with the same disposable fixture and
binary arguments, replacing `run.py` with `window_cases.py` and choosing a new
output directory. These cover the exact cutoff, late input outside the window,
and historical snapshot restore. For arrivals `10,0,11`, the monotone daemon
watermark and independent SQL checkpoints both select `10,11`. The late-input
case remains an exploratory delivery profile even when these outputs agree:
the original snapshots leave the expired occurrence without SQL evaluation.
The controller preserves that gap, then evaluates the three delivered observations
at their original event times (`0,10,11`) against the retained inventory. The fourth
normalized observation remains explicitly excluded. Recovery requires no match
at `0` or `10` and exactly contributions `e0,e2` at `11`; it adds three queries and
two inventory reads. Report version `pipeline-window-boundaries/4` records this
recovery separately from the original daemon/snapshot comparisons.
Use `--literal-windows` to retain the original gap without recovery. Agreement
does not establish general late replay, scheduling completeness or arbitrary rule
parity.

## Processing completeness and retained errors

Every case retains `coverage.json` and `replay.json`, keyed by immutable source
hash and ordinal, alongside the normalizer's occurrence IDs. Stage receipts
distinguish verified processing, known failures, rejected or unsupported input,
and uncertain effects. Error records retain typed codes, causal chains, stage,
attempt and recovery action. Unknown failures stop qualification; missing
acknowledgements require effect verification before redelivery.

Semantic expectations can pass while scheduled periodic correlation windows
leave an input unevaluated. By default, the controller preserves each of the six
expected gaps in `initial-coverage.json` and `initial-replay.json`, then performs
read-only recovery on the complete retained inventory. It verifies the raw source
hash first, then checks every physical delivery, including exact retransmissions,
before and after querying all four original event-time checkpoints. Independent expected
results and successful query completion are required before recording recovery
receipts. `recovery.json` retains the comparisons; the final `coverage.json` and
campaign `all_data_processed` describe the reconciled result.

Recovery adds four queries and two physical-inventory reads per affected case.
It neither redelivers inputs nor publishes alerts. It qualifies this finite,
isolated inventory; it is not a continuous scheduler or a throughput optimization.
Changed source bytes, missing or extra physical rows, uncertain ingestion,
incomplete queries and unexpected results fail the campaign.

Use `--literal-periodic` to reproduce the original six gaps without recovery.
That mode reports `qualified_with_coverage_gaps` and `all_data_processed=false`.
See [completeness and verified replay selection](../../docs/completeness.md)
and the [open issues](../../docs/known-issues.md). Production durable receipts
remain a separate integration.
