# Execution and recovery contract

The finite comparison fixtures report `rsigma-comparison/2`. A semantic change
requires a version change. The declared inputs, time model and acknowledgements
are implemented in the [comparison contract](../tests/pipeline-comparison/contract.py).

## Bucket-to-bucket stage boundaries

The intended chain reads source objects, decodes them to JSON, normalizes the
JSON, detects on normalized objects and publishes results. Each stage writes its
own output bucket. Normalizr takes JSON. Source adapters handle EVTX or Zeek
upstream. Bind work to the input bucket/key and content digest, processor/rule
versions and destination. Verify the committed output, retain the completion
receipt and keep originals and error records through reconciliation.

The RustFS experiment uses four buckets for source NDJSON, fixture-transformed
JSON, RSigma results and published alerts. The transformations are synthetic.
The daemon/SQL comparison verifies a separate Normalizr boundary. [S3 recovery experiment](../experimental/promise-recovery/README.md)

## Normalized artifact boundary

The controller accepts aligned `normalizr.event/4`, `windows-zeek/4` and
`normalizr.windows-zeek/4` JSONL artifacts, or matching historical v3 profiles.
Verify source bytes, schema/layout, ordered outcomes and accepted payloads
before dispatch. For compact `normalizr.evidence/1` journals each accepted
outcome binds its payload by position and canonical digest. Require a bijection
and preserve original ordinals for rejected/unsupported rows. V4 requires a
`normalizr.raw/2` receipt and archived source bytes. V3 compact journals bind
`normalizr.raw/1`. Expanded V3 requires its matching verifier.

The engines receive full nested payloads plus explicit transport ID and time.
Dotted rules traverse nested fields. [Pipeline comparison](../tests/pipeline-comparison/README.md)

## Event identity and replay

The fixture occurrence ID is `normalization_object_id:ordinal`. Re-export in a
different object may assign a new identity. The finite controller binds each ID
to the SHA-256 of sorted compact UTF-8 projected JSON, with nonfinite numbers
refused. It rejects a conflicting payload before either engine receives it and
leaves the ledger unchanged.

For identical retransmission, HTTP evaluates the event again. SQL retains the raw
delivery and removes duplicate `(event_id,timestamp,data)` tuples in the source
view. Compare full multisets so duplicate effects remain visible. Hosts must retain
their own occurrence identities across attempts.

## Time, windows and late arrivals

The comparison accepts nonnegative whole Unix seconds. Standalone SQL detections
read all stored deliveries. The daemon evaluates each incoming occurrence.
Correlation scenarios use five-second closed intervals.

| Property | HTTP daemon | SQL correlation snapshot |
| --- | --- | --- |
| Clock | Maximum admitted input timestamp or explicit eviction time | Explicit `as_of` |
| Bounds | Inclusive watermark minus duration through watermark | Inclusive `as_of − duration` through `as_of` |
| Expiry | Drops expired entries at any position, preserving survivor arrival order | Filters candidate rows to the interval |
| Restore | Restores clock and state without wall-clock expiry | Evaluates stored rows at the specified instant |

Even an unmatched event advances the watermark when admitted to timestamped
correlation evaluation. Decoder, filter and routing drops do not. Sliding
correlations skip updates for inputs older than the lower bound. Detections
still run. Child occurrences and suppression use evaluation time, while evidence
retains original timestamps. Reset, empty windows and compatible reload preserve
the watermark. Inactive groups are evicted lazily or by explicit/capacity eviction.

The ordered profile rejects event-time reversal. The exploratory profile accepts
late input, records it and disables general snapshot-parity claims for that run.
Exact retransmission also disables parity. Comparison requires aligned clocks,
ordered time and equal multiplicity. Snapshot time may not rewind or precede a
delivered event. In the `10,0,11` boundary case, only `10,11` contribute to the
daemon's final window. Retain separate coverage evidence for expired input.

## Scheduled event-time replay

For runner replay use `Schedule::with_event_history` or a `CorrelationOutput::Events`
deployment with a complete history origin and frozen source. `due(committed,
observed_at)` yields consecutive half-open intervals ending no later than
`observed_at - allowed_lateness`. Persist output acceptance before updating the
cursor. On retry restore the cursor, original deployment and frozen source.

The finite fixture checks inventories and completed queries including nonmatches,
cross-interval contributions, exact retries and session anchors for sliding,
tumbling and session rules. For beyond-lateness arrivals, backfill every
potentially affected committed interval against an explicitly selected new
source. Preserve original attempts and the forward cursor. Reconciliation may
add, amend or retract a finding. [Run the scheduled fixture](../rsigma-antalya-runner/README.md#scheduled-replay-qualification)

The comparison controller separately recovers periodic and expired-late-input
SQL gaps from a verified final inventory. Keep the original incomplete receipts
alongside the recovered evaluation evidence. Literal-only switches reproduce the
original schedule. [Coverage and recovery limits](completeness.md#fixture-proof-limits)

## What an acknowledgement establishes

| Observation | Fact established |
| --- | --- |
| HTTP `accepted` | The reported lines entered the input queue. |
| Processed counter | Evaluation completed. |
| SQLite snapshot containing the event | Detector state at that checkpoint. |
| Graceful shutdown | The process exited cleanly. Verify saved state by readback or restoration. |
| Completion-verified SQL result | The query completed. Verify the cursor and record the result before publishing. |
| Verified S3 object | Matching effect bytes are retrievable. |
| Resolved orchestration task | The task has a completion record. |

Inspect task state and effect bytes independently. A pending task without an
object requires reconciliation. A matching object permits completion without
repeating the effect. A resolved task with a missing or mismatched object must
fail closed. Stable effect keys exclude retry attempt IDs.

## Qualification limits

These finite profiles cover the declared clocks, sources and boundaries.
Distributed watermarking, worker fencing, compaction/retention and atomic
cross-service publication require installation-specific qualification.
