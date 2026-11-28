# Execution and recovery contract

The comparative fixtures declare `rsigma-comparison/2` in each case report.
The contract is executable in `tests/pipeline-comparison/contract.py`; changing
its semantics requires a version change. It describes the tested interfaces,
not a production orchestrator or universal equivalence between the engines.

## Bucket-to-bucket stage boundaries

The target chain uses a separate S3 bucket at each data boundary:
source objects → decoding/adaptation → JSON objects → normalization → normalized
JSON objects → detection → detection results → publication/comparison results.
Each arrow through a processor reads the preceding bucket and writes the next;
Normalizr receives JSON only. EVTX conversion and other source adapters, including
Zeek inputs, are upstream work. A worker may use local scratch space internally,
but a local filename or an in-memory response is not an inter-stage receipt.

A stage's work identity must bind its input bucket/key and exact content digest,
processor/rule/plan versions and output destination. Before passing work to the
next stage, verify its committed output and retain the completion receipt.
Acknowledgement, detector checkpointing and publication remain separate facts.
Retain original inputs and failure records until the failed or uncertain work
has been reconciled and replay has verified the missing stage. The target also
requires durable error records; current fixture reports retain them locally.

The S3 experiment exercises a finite four-bucket chain with RustFS: source
NDJSON, transformed JSON artifacts, rsigma results and published alerts. Its
fixture transformations do not execute debinarizr or Normalizr. The daemon/SQL
comparison remains a separate fixture; this S3 experiment does not yet qualify
the SQL path's bucket handoffs or a production completeness coordinator.

## Normalized artifact boundary

The fixture consumes JSONL artifacts with aligned `normalizr.event/4`,
`windows-zeek/4` and `normalizr.windows-zeek/4` profiles. Historical artifacts
require the corresponding aligned v3 profiles.
Accepted nested payloads and ordered outcomes are separate files, bound with the
layout and source bytes by the receipt. The actual normalizer verifier and the
controller both check them before any event is delivered. Complete payloads enter
the engines with explicit reserved transport identity/time; no legacy flat aliases
are manufactured. Dotted rule fields access the nested canonical paths.

Current `normalizr.evidence/1` outcomes reference accepted payload rows by
position and canonical content digest. The controller checks their ordered
bijection and reconstructs `object_id:ordinal`; rejected and unsupported records
retain their original ordinals. Current v4 artifacts require the compact journal,
its referenced `normalizr.raw/2` receipt and the archived source bytes. Historical
v3 compact journals require `normalizr.raw/1`. Expanded v3 outcomes require
their matching verifier. No representation is inferred from
missing fields when a physical evidence version is declared.

This is a direct runner/daemon qualification. Detectr has a prepared-task library
adapter alongside its planning CLI; this fixture does not qualify execution through
that consumer or S3 handoffs. See the [runner consumer contract](runner-consumer.md).

## Event identity and replay

An event ID is the committed normalization object ID followed by its ordinal.
It identifies an occurrence within that object. It is not a global semantic
identity: exporting the same source event into another object may produce a new
ID. Production sources must choose and retain their occurrence identity across
transport attempts. Attempt IDs, arrival times and worker identities must not
replace it.

The controller binds each ID to the SHA-256 of its canonical projected JSON
(sorted keys, compact UTF-8 encoding, no nonfinite numbers). An identical retry
is recorded as `exact_retransmission`. Reusing an ID with different content is
refused before either engine receives it; rejected input does not mutate the
ledger. This finite in-memory ledger is a test admission check, not a durable
production deduplication service.

The two declared replay policies deliberately differ:

| Path | Exact retransmission | Conflicting payload for the same ID |
| --- | --- | --- |
| HTTP daemon | Evaluated again; can increase a correlation count | Refused by the controller |
| SQL source | Raw delivery retained; the source view removes the identical `(event_id,timestamp,data)` tuple | Refused by the controller |

Result comparison preserves duplicate multiplicity. A policy difference is
reported rather than erased by normalizing alert counts after execution.

## Time, windows and late arrivals

The finite profile uses nonnegative integer Unix seconds. Correlation scenarios
use a five-second window; standalone detection queries have no time filter and
read all stored delivered occurrences. Their manifest declares this unwindowed
scope and never claims snapshot parity with one incoming daemon event. Subsecond events are refused. Event time is preserved from the derived
observation; delivery time and SQL evaluation time are recorded separately.
An SQL evaluation instant must not rewind or precede a delivered event.

| Property | HTTP daemon | SQL snapshot |
| --- | --- | --- |
| Evaluation clock | Monotone maximum of admitted timestamped inputs and explicit eviction times | Explicit `as_of` |
| Lower boundary | Inclusive watermark minus duration | Inclusive `as_of − duration` |
| Upper boundary | Inclusive watermark; inputs cannot rewind it | Inclusive `as_of` |
| Expiry implementation | Removes expired entries at all positions, preserving survivor arrival order | Filters every candidate row by the declared interval |
| Restore | Restores clock and correlation state without wall-clock expiry | Re-evaluates stored rows at the explicit instant |

Every timestamped input admitted to correlation evaluation advances the daemon
watermark, even if it matches no rule. Decoder/filter/routing drops and errors
do not advance it. Unknown schemas admitted by `OnUnknown::Evaluate` still
participate in correlation evaluation and its clock policy.
A sliding correlation skips updates for inputs older than its lower bound;
ordinary detections still run. Child occurrences and suppression use evaluation
time, while original evidence preserves physical timestamps. The watermark
survives empty windows, reset and compatible reload. Inactive groups are maintained
lazily until touched or explicitly/capacity evicted. This policy covers sliding
windows; general late-event behavior for other modes remains separately qualified.

For ordered arrivals with SQL `as_of` equal to the incoming timestamp and no
retransmissions, the fixtures can compare the same trailing interval and input
multiplicity. An exact retry permanently disables snapshot-parity eligibility
for that run because the two declared replay policies differ. The report separates
clock eligibility from occurrence multiplicity. These are necessary profile
conditions, not proof that arbitrary rules are equivalent. A manually advanced SQL
checkpoint can also differ from the daemon watermark when no input advances it.

`DeliveryLedger(profile="ordered")` refuses event-time reversal.
`profile="exploratory"` accepts it, records lateness and permanently marks that
run as ineligible for general snapshot-parity claims. The comparative campaign
uses the exploratory profile with independent expectations for each path.
Production policy must select ordering, buffering/watermarks, rejection or
correction semantics before generalizing those comparisons.

The boundary campaign includes exact cutoff, delayed input outside the window,
and historical snapshot restore. The `10,0,11` witness requires the corrected
daemon contribution pair `10,11`, with unchanged independent SQL expectations.
Its output agreement does not turn late delivery into an ordered profile or
supply the expired occurrence's missing SQL coverage receipt.

## Scheduled event-time replay

The runner's separate replay profile uses `Schedule::with_event_history` (or an
`Events` deployment), a complete fixed history origin and frozen sources.
`due(committed, observed_at)` emits consecutive half-open intervals only up to
`observed_at - allowed_lateness`. Restore the committed cursor, original deployment
and frozen source descriptor before retrying. Iterating a plan does not commit it.

The finite Antalya qualification uses five-second intervals and four seconds of
allowed lateness. Count and ordered rules run with sliding, tumbling and session
windows over nominal, out-of-order and exactly retransmitted inventories. The
inventories are frozen before scheduling: this qualifies event-time replay, not
a real-time ingest buffer or arrival-order daemon parity. A verified physical
inventory plus completion of the rule query establishes input coverage within
its emit interval, including negative matches. Matching alert lists alone do not.
Cross-interval cases require earlier contributions. A continuous seven-event
timeline over twelve seconds verifies greedy session boundaries with a
five-second hard span cap: the two completed three-event groups retain their
original anchors and contributions across emit intervals.

The fixture persists output acceptance before the cursor, restores deployment,
source and journal from disk, and repeats the query without duplicating occurrence
IDs. Beyond-lateness data requires an explicit new-source backfill over every
potentially affected committed interval. The forward cursor stays unchanged.
Reconciliation can add, amend or retract an occurrence; the exercised `count == 2`
case retracts the old trigger and adds an earlier one after a third event arrives.
Original attempts and evidence remain retained. The on-disk controller is a test
fixture; production transactional acceptance and publication still belong to LO/the
host. It does not establish arbitrary crash recovery or distributed exactly-once
publication, and full replay remains subject to the declared history/state budgets.

The six literal periodic coverage gaps remain valid under their original schedule.
This separately declared profile does not rewrite their expected outcomes. Run
its [qualification command](../rsigma-antalya-runner/README.md#scheduled-replay-qualification)
to verify the scheduling, source and output APIs together.

The comparison controller also provides [finite SQL-read recovery](completeness.md#fixture-proof-limits)
for its periodic and expired-late-input gaps. It retains the original incomplete
receipts, verifies the final stored inventory and evaluates original event-time
checkpoints against independent expected results. Its recovered evaluation receipts
do not acknowledge publication of the resulting alerts. The literal-only switches
preserve reproduction of the original scheduling gaps.

## What an acknowledgement establishes

| Observation | Established | Not established by that observation alone |
| --- | --- | --- |
| HTTP `accepted` | Event entered the input queue | Evaluation, saved detector state, alert publication |
| Processed counter | Evaluation completed | Saved state or delivered output |
| SQLite snapshot containing the event | Detector state at that checkpoint | Later evaluated events or external alert acknowledgement |
| Successful graceful shutdown | Process exited cleanly after its shutdown path | Durable output or snapshot without readback/restore verification |
| Completion-verified SQL result | Query completed and result is admitted | Alert publication or downstream receipt |
| Verified S3 object | Matching effect bytes are retrievable | Durable task completion |
| Resolved orchestration task | Completion record exists | Matching external effect still exists |

A retry decision must examine orchestration state and the retained effect
separately. Pending task plus no object is unexecuted or unconfirmed, not proof
of lost committed work. Pending task plus a matching object permits completion
without repeating the effect. Resolved task plus a missing or mismatched object
is inconsistent and must fail closed.

The [S3 recovery experiment](../experimental/promise-recovery/README.md) binds
work identity, effect identity and completion receipts separately. The replay
attempt is excluded from stable effect keys. Real conditional writes and full
content verification demonstrate recognition of an existing effect; durable
orchestration alone does not make detector state durable or suppress duplicate
publications to other sinks.

## Qualification limits

The profile does not define a production distributed watermark, concurrent
worker fencing, cursor discovery, retention/compaction, atomic commits spanning
services, or exactly-once bus delivery. Those require their own contract and
failure cases. The fixtures expose their clock and acknowledgement assumptions
so operational comparisons can reject an incompatible profile instead of
silently interpreting different behaviours as equivalent.
