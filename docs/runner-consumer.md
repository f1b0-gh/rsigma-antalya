# Runner consumer contract

Detectr can use the runner as a finite detection worker. Pipelinr owns durable
work, scheduling, retries, S3 publication and completeness accounting. The
runner owns bounded query execution and decoding; it has no task database.

## Prepare and retain

Use `prepare_scan` or `data::prepare_qualified_scan` with the retained source
manifest, explicit window and rule collection. Incompatibility must stop
preparation with its typed report or error. Keep the entire `PreparedSelect`:
SQL, typed parameters, required settings, database, rule identity and source
binding belong together. SQL text alone is not an executable handoff.
The prepared settings also retain correlation planning defaults. Host options
can override those implicit defaults; an explicit backend/host disagreement is
still rejected before authorization. Retain the resulting effective settings.

For versioned occurrence output, compile a `Deployment`, authorize its prepared
query, and create `MatchRun` with the host's retained logical run identity.
Retain `MatchRun::descriptor()` and its intent digest. The host supplies and
verifies data-contract/mapping identities; merely recording those hashes does
not prove source conformance.

`Runner::admit` allocates a local attempt. `Runner::prepare` returns its
`RecoveryReceipt` before data dispatch. Persist the endpoint, query ID, marker,
principal and optional `log_since` before calling `start` or `complete`.
Restoring that receipt permits reconciliation, not authorization to execute a
new query. Retain host authorization separately. Credentials are not part of
the persisted receipt.

## Share a scan across detections

`batch::PreparedDetectionBatch::new` consumes unapproved, source-bound flat
detection drafts: 2–16 by default, up to 64 with an explicit `BatchLimits.max_rules`.
It requires the same source manifest, snapshot, tenant, window,
parameters, settings, database and hit profile. Deployment-bound members must
share a tenant and stream; each retains its own rule revision. Duplicate rule IDs,
mixed bound/unbound deployments, correlations, confirmation queries and unsupported
original-event profiles are refused. The SQL limit is 1 MiB or the smaller effective
parser limit. This is an explicit host grouping choice, not a total rule-set limit.
Shared scans retain the existing output limits: by default 100,000 rows, 8 MiB
per attempt, 4 MiB per Arrow batch and 32 MiB total buffered data. Overlap multiplies
result rows, so even a small rule group can reach these limits. The host must size
groups and explicitly budget any larger output; faster SQL does not relax those
completion or memory limits.

Authorize the final batch once. Create `BatchMatchRun` from the approved batch,
a distinct host batch-run identity and one `BatchMemberRun` per deployment/logical
run, then call `Runner::admit_batch`. Retain the batch descriptor and every member
dependency before dispatch. The descriptor serializes the source manifest once;
the approved fingerprint binds the ordered membership and member revisions.

The usual prepare, cancellation, reconciliation and verified-completion lifecycle
applies to the one physical request. `BatchMatchRun::decode` borrows that accounted
Arrow result and dispatches its reserved UInt16 ordinals to genuine rule contexts.
Overlapping matches remain separate findings, with the same occurrence identities
as individual execution. No member completes until the entire cursor is exhausted
successfully. `BatchOutputCompletion` includes every member, including zero matches;
member `result_rows` counts dispatched rows, while the root counts the physical
result. An invalid or null ordinal, a late decoding error or a failed remote query
prevents completion for the whole batch. Host publication still needs complete
evidence and downstream accounting.

For LO dispatch, explicitly register the `BatchRunIntent` version-2 argument schema
for `antalya.query` in the host domain. Retain it under the batch logical run and
use its `start_admitted` method with the original invocation, binding and receiver
permit. Single-rule `RunIntent` remains version 1 and rejects batch arguments;
member `MatchRun` contexts cannot be used for single-rule intake or decoding.
The verified result retains its batch kind; the legacy `alerts::decode_verified`
API also refuses it, even if a caller supplies the physical batch ID as a rule ID.
The batch descriptor uses version 2 for governed members, retaining each member's
full registry binding; ordinary batch descriptors and batch completion use version
1 in their own schemas.
The explicit detection constructor still refuses correlations. The catalogue
planner below uses the same batch execution protocol for eligible correlations.
Neither API changes Detectr's existing consumer automatically.

## Automatically plan correlation scans

Call `batch::prepare_catalog(&[(&deployment, interval), ...], &source)` for a
catalogue scan, or `plan_scans(drafts)` for existing unapproved drafts. The result
contains `PreparedScan::Individual` or `PreparedScan::Shared`; the latter uses
`PreparedRuleBatch` / `ApprovedRuleBatch` (aliases of the existing batch types).
This is automatic eligibility selection, without an optimization switch.
Single-deployment preparation remains available and produces an individual query.

A shared group contains 2–16 tumbling `event_count` / single-field `value_count`
correlations over the same flat detection, fixed source manifest/snapshot, tenant,
scan window, groups, settings and parameters. Deployment members share a tenant
and stream. Count thresholds may differ; distinct members must normalize the same
field, and each retains its exact or `approx` policy and ordinary key encoding.
Source canonicalization runs before the common detection, preserving duplicate
checks. Each emitted member retains its own identity and complete contribution
list, with the ordinary 4,096-contribution source-scan bound.

JSON/carrier profiles, aliases, logical clocks, custom runtime controls, chains,
sliding/session windows, event output, original payload output and exact
confirmation requests stay individual. Incompatible distinct fields cannot join
through an intervening count member. SQL size limits also trigger individual
planning. Duplicate rule IDs are an error. Catalogue preparation is bounded to
1,024 drafts and 16 MiB of retained SQL/planning fragments; source preparation's
existing smaller caller limits still apply. Optional plans are dropped when they
would exceed those preparation limits.

Authorize the resulting physical requests, then use `Runner::admit` and
`MatchRun` for individuals or `Runner::admit_batch` and `BatchMatchRun` for shared
requests. Retain each member's descriptor/accuracy policy alongside the shared
intent. The existing output budgets above apply to the whole shared request:
combined results can exceed them even when individual results would fit. There
is no automatic redispatch after failure and no partial member completion. The
host owns retry authorization, durable evidence and downstream acceptance.

Use `Deployment::prepare_batch_exact_confirmation(&approved_batch, &source,
interval)` to confirm one approximate member. It replays the full original source
in exact mode, checks the member revision, source identity and interval, and links
`confirmation_of` to the shared request fingerprint. Authorize the new individual
request with a separate logical invocation; confirmation drafts are not batched.

## Complete, decode and publish

HTTP admission and Arrow EOF are insufficient. Only `take_verified` exposes a
result after verified remote completion. `MatchRun::decode` binds that result
to the original retained receipt and query context. Consume `next_draft` until
it returns `None`; a decoding failure or an unfinished cursor cannot produce
`OutputCompletion`. A fully decoded zero-match query produces a completion
record with zero matches.

`MatchEnvelope` and `OutputCompletion` use `version: 1`. An exact original
`RunDescriptor` uses version 1; estimated or confirmation contexts use version 2
with their accuracy binding. These are separate from source-manifest and evaluator-snapshot
versions. Consumers must check the record's version and schema in its expected
context; an output completion is neither an S3 commit nor a task acknowledgement.
Store contribution/event evidence and output envelopes before advancing host
progress. Every required query needs its own completion, including zero matches.

In a multi-query job, a later query's failure does not invalidate an earlier
verified result. Retain that success and the failing attempt's typed cause;
do not mark the whole job complete. `Unknown` means remote execution may still
be running. It retains capacity and cannot publish rows or be retired. Use
`cancel`/`reconcile` and preserve the original receipt before deciding whether a
new attempt is permitted. Confirmed cancellation does not prove that downstream
publication never occurred.

## Qualification

`tests/execution.rs` exercises prepared receipts, completion gating, truncated
responses, cancellation, unknown execution and preservation of earlier results
after a later query fails. `tests/live_antalya/output.rs` checks the public
decoding/output path against the actual engine, including zero matches and
unfinished-cursor refusal. Run the runner checks and live fixture described in
the [runner guide](../rsigma-antalya-runner/README.md).

`tests/detection_batch.rs` checks grouping and authorization. The batch cases in
`tests/execution.rs` check Arrow dispatch, complete/empty output, malformed tags,
memory ownership and real LO permits/refusals. `tests/detection_batch_live.rs`
compares complete individual/batch occurrence identities on two pinned Iceberg
snapshots through the actual bearer, catalog, Arrow and completion path.

The [pipeline comparison](../tests/pipeline-comparison/README.md) independently
qualifies actual Normalizr v3 nested JSON, dotted rule paths, Windows path
matching and occurrence identity. Its explicit fixture adapter converts public
XML to Windows JSON; it does not qualify a binary EVTX decoder.

Detectr's `plan-sql` CLI emits a reviewable SQL plan, not an executable handoff.
Its library `prepare_sql` instead retains the complete `PreparedSelect` in a
`SqlTask`. Authorization returns the runner's approved query and a result binding;
`SqlResultBinding::decode` checks the verified result against the original retained
recovery receipt. The host still drives dispatch, completion and reconciliation.

The current Detectr SQL profile admits stateless detection rules over sealed hot
sources with version-1 manifests. Iceberg and stateful SQL correlations are runner
capabilities outside that consumer profile. These RSigma runner tests do not
establish Detectr/S3 end-to-end recovery or distributed worker fencing; qualify
the consumer and its retained host artifacts separately.

## Governed site exceptions

`registry::RegistryDeployment` consumes a validated `rsigma_data::registry::PreparedPackage`
version 2. The decoder must receive the host's expected scope and compiler,
processing and catalogue identities. `prepare_scan` returns enforced queries and
separate positive observation queries. Both use the prepared Sigma collections;
observations count targeted detection inputs after shared Git filters and before
all operational enforced exclusions. They do not estimate final correlation alerts.

Scheduled callers use `Deployment::compile_registry` or
`Deployment::compile_registry_observation` with the existing schedule and executor.
An observation deployment selects an explicit exception revision and detection
rule. Configure its output stream as observations. It does not modify the normal
rules or correlation grouping. `MatchRun` descriptors retain the exact package,
generation, scope, context, lease and optional observation revision.
The package scope names the owning pipeline. Its individual scheduled detection
and observation streams have separate deployment identities; a stream name need
not equal the pipeline name.

Registry leases are wall-clock admission bounds, separate from event timestamps.
Preparation, authorization, runner admission and actual transport start check the
lease. The transport uses the earlier of the host's deadline and registry expiry.
Governed dispatch also requires a reviewed Antalya JWT receiver profile whose
refusal bound (expiry plus lag/precision) is no later than that deadline. Use
`Runner::prepare_with_receiver` or an appropriately reviewed client configuration;
a credential that outlives the lease is refused, not downgraded.
A request admitted before expiry may finish and retain its original evidence;
expiry does not retroactively turn an executed request into a zero-match result.
Queued work cannot start at or after expiry. A failed refresh does not extend a
lease, clear filters or switch to the ordinary YAML path. The host installs a
complete new deployment revision through its existing controller.

Governed bundles use version 5 and retain exact original package JSON bytes.
`restore_registry` requires externally supplied scope/context and a validation
timestamp within the original lease. Cold read/reconciliation may use a trusted
retained admission timestamp; this does not authorize new work. Preparation and
actual dispatch independently check the current clock. The ordinary `restore`
path refuses governed bundles. Legacy explicit YAML APIs
remain available for callers that do not request registry governance. They are
not registry activation APIs.

The SQL processing qualification is `registry::processing_digest(source)`.
It binds the declared field types, literal mappings, identity/clock fields and
clock fallback. Snapshot IDs and windows are independently pinned by query
provenance and do not change this digest. The governed SQL path requires literal
`site.id` mapping to `ecspect.target.ingestion_site.id`; arbitrary projections and
alternate site aliases are refused. Nullable values remain ordinary nonmatches
for an exception. Exact source schemas that lack this declared column are refused
at qualification, rather than being guessed or silently remapped.

Per-occurrence payloads retain stable scope/context and observation identity.
The full package/generation/lease is retained in each run descriptor and receipt.
Lease renewal therefore does not change an otherwise identical occurrence ID or
immutable payload. Observations have a distinct occurrence namespace from normal
detections.
