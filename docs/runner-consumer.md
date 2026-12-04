# Runner consumer contract

The runner executes finite, source-bound queries. The host supplies authorization
and owns durable work, source retention, retries, publication and completeness.

## Prepare and retain

Prepare with `source::prepare_scan` or `data::prepare_qualified_scan` against
the retained manifest, collection and interval. Retain the entire
`PreparedSelect`, including typed parameters, effective settings, database,
rule identity and source binding. Host settings can override implicit planning
defaults. Explicit backend/host conflicts and incompatible contracts fail before
authorization.

For versioned occurrences, compile a `Deployment`, authorize its prepared
query, and create a `MatchRun` with the original logical run ID. Retain its
descriptor, intent digest and the host's verified contract/mapping identities.

1. Call `Runner::admit` to allocate an attempt.
2. Call `Runner::prepare` and persist its `RecoveryReceipt` (endpoint, query ID,
   marker, principal and optional `log_since`) before `start` or `complete`.
3. Keep authority and credentials separately. Restoring the receipt lets the
   host reconcile the original attempt. Starting new work needs authorization.

## Share a scan across detections

`batch::PreparedDetectionBatch::new` accepts 2–16 unapproved flat detections by
default, up to 64 with an explicit `BatchLimits.max_rules`. Members must share
the manifest/snapshot, tenant, window, hit profile, database, settings, parameters
and registry binding. Deployment-bound members must also share tenant and stream.
Duplicate rule IDs, mixed bound/unbound members, correlations, confirmations and
unsupported original-event profiles are refused. The SQL ceiling is 1 MiB or a
smaller effective parser limit.

Authorize the final batch once. Supply a host batch-run ID and a
`BatchMemberRun` per deployment/logical run to `BatchMatchRun`, then call
`Runner::admit_batch`. Retain the descriptor and member dependencies before
dispatch. Its ordered membership and revisions are bound to the approved
fingerprint. For LO, register version-2 `BatchRunIntent` arguments for
`antalya.query` and call `start_admitted` with the original invocation, binding
and receiver permit. A single-rule `RunIntent` uses version 1.

`BatchMatchRun::decode` dispatches reserved UInt16 ordinals to their rule
contexts. Overlapping matches preserve each rule's individual occurrence ID.
Malformed ordinals, remote failure or an incomplete cursor prevent completion
of every member. `BatchOutputCompletion` includes zero-match members and counts
each member's dispatched rows alongside the physical result count. Single-rule
decoders reject batch results. Batch descriptor versions are 1 for ordinary
members and 2 for governed members. Batch completions use version 1.

The default limits are 100,000 physical output rows, 8 MiB per attempt, 4 MiB per
Arrow batch and 32 MiB buffered across attempts. Size groups for combined output,
including overlaps, and explicitly budget any larger limits.

## Automatically plan correlation scans

Call `batch::prepare_catalog(&[(&deployment, interval), ...], &source)`, or
`plan_scans(drafts)` for prepared drafts. The result contains
`PreparedScan::Individual` and/or `PreparedScan::Shared`. Shared groups contain
2–16 tumbling `event_count` or single-field `value_count` correlations with
the same flat detection, source, tenant, window, groups, settings and parameters.
Count thresholds can differ. Distinct members must normalize the same field and
retain their own exact or approximate policy. Each member preserves its identity
and contribution list (source limit 4,096).

Chains, aliases, JSON carriers, logical clocks, custom runtime controls, sliding
or session windows, event/original output, confirmations and incompatible or
oversized groups use individual plans. Duplicate rule IDs fail preparation.
The catalogue limit is 1,024 drafts and 16 MiB of retained SQL and planning
fragments. Optional plans can be discarded to fit the latter limit.

Authorize each physical request after planning. Use `Runner::admit` and
`MatchRun` for individuals, or the batch protocol above for shared scans. A
failed batch requires a host retry decision. To confirm one approximate member,
use `Deployment::prepare_batch_exact_confirmation` with the approved batch,
original source and interval. This exact individual replay binds the shared
fingerprint in `confirmation_of` and requires a separate authorized invocation.

## Complete, decode and publish

Call `take_verified` after remote completion. `MatchRun::decode` checks the
verified result against the original receipt and query context. Drain
`next_draft` through `None` to obtain `OutputCompletion`. A fully decoded empty
result has zero matches. An unfinished or failed cursor cannot complete.
Persist output envelopes, contribution evidence and each required completion
before advancing host progress.

`MatchEnvelope` uses version 1 for microsecond observations and version 2
for nanosecond observations. Version 2 preserves the signed source instant in
`event_time_nanos` and the floor in `event_time_micros`. Its contribution
manifest also uses version 2, with signed nanoseconds in each event timestamp.
`OutputCompletion` uses version 1. `RunDescriptor` uses
version 1 for ordinary exact results, 2 for estimates and exact confirmations,
and 3 for governed runs. Decode each record under its own schema.

Retain earlier verified results when a later query fails, together with the
failing attempt's typed cause. An `Unknown` attempt retains capacity and cannot
publish or retire. Reconcile or cancel it using the original receipt. Check
downstream state separately before retrying publication.

## Governed site exceptions

`registry::RegistryDeployment` accepts a V1 `rsigma_data::registry::PreparedPackage`.
Supply the host's expected scope, compiler, processing and catalogue identities
to the decoder. `prepare_scan` returns enforced queries and separate candidate
queries for targeted detections after shared Git filters and before operational
exclusions. Candidates measure inputs to correlations. [Package semantics](registry-package.md)

Scheduled execution uses `Deployment::compile_registry` or
`compile_registry_observation`. The latter selects an exception revision and
target detection for a separate observation stream. The scope's pipeline can
own multiple streams. `registry::processing_digest(source)` binds field types,
literal mappings, identity/clock fields and fallback. The literal logical
`site.id` must map to `ecspect.target.ingestion_site.id` with a supported string
type. Arbitrary projections, alternate aliases and missing columns fail source
qualification. Snapshot and interval remain independently bound to the query.

Preparation, authorization, admission and actual transport start check the
exclusive wall-clock expiry. The earlier of host deadline and registry expiry
bounds dispatch. The reviewed Antalya JWT receiver's refusal time, including
lag and precision, must fit that deadline. Supply it via
`Runner::prepare_with_receiver` or the reviewed client configuration.
Already-admitted work may finish with its original evidence. Failed refresh
leaves the original expiry in force. Install a complete new revision for new work.

Governed deployment bundles use version 5 and retain exact original package
bytes. Use `restore_registry` with trusted scope, context and a timestamp inside
the original lease. A retained admission timestamp permits historical recovery.
New work rechecks the current clock. The descriptor binds the package digest,
generation, scope, context, lease and observation revision. Stable per-occurrence
payloads bind scope, context and observation identity, so lease renewal preserves
an otherwise identical occurrence. Observations use their own identity namespace.

## Qualification

Runner tests cover prepared receipts, partial jobs, cancellation and unknown
execution. Live tests cover zero matches, cursor exhaustion and batch/individual
identity across two Iceberg snapshots. The pipeline comparison separately
consumes verified Normalizr output. [Runner checks](runner.md#checks) ·
[Pipeline fixture](qualification/pipeline-comparison.md)

Detectr's `plan-sql` output supports review. Its library `prepare_sql` retains
the executable `PreparedSelect` in a `SqlTask`. Authorization yields an approved
query and a `SqlResultBinding` for decoding against the original receipt.
Qualify the installed consumer and its publication/recovery path with their own
sources and fixtures. [Continuous host](continuous-host.md)


## Scanning UTC nanosecond Iceberg data

The REST catalogue verifier accepts Iceberg table formats 2 and 3. Both require
the expected table UUID, the retained snapshot, and the original route. Select
the clock from the physical schema. For a nanosecond event column, declare
`DateTime64(9, 'UTC')` and use `ScanWindow::new_nanos(from, to, history)`.
All three arguments use signed Unix nanosecond ticks. The emitted interval is
half-open. A retained window records `unit: "nanoseconds"` and the exact cutoff.
Use `Schedule::due_nanos` for forward work and `backfill_nanos` for replay.
The deployment cadence and lateness configuration retain their microsecond units.

The cold scan compares signed ticks from `toUnixTimestamp64Nano(ts)`. In Antalya
26.8.34.20001 a native DateTime64 predicate on an hour-partitioned Iceberg v3
table can incorrectly prune the row at −1 ns. The interoperability regression in
`tests/sources/nanoseconds.rs` checks the epoch boundary, adjacent events and
their correlation contributions against the pinned snapshot. The hot-copy
adapter currently admits microsecond columns.
