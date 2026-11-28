# RSigma Antalya runner

Version `0.1.0` of the Antalya execution adapter. It supports retained MergeTree
sources, explicit Iceberg snapshots, hot/cold overlap deduplication, contract-bound
ECSpect projections and correlation evidence.

The runner is maintained at the repository root in its own Cargo workspace.
Detect is not a dependency; any future Detect binding remains separate and
experimental. Callers own publication, retention, receiver policy and result
acceptance. The adapter has no private durable scheduler, journal or PostgreSQL
backend. Its LO/GNAP bindings preserve task and authorization ownership.
See the [consumer contract](../docs/runner-consumer.md) for prepared recovery
receipts, complete decoding, zero-match completion and partial job failures.
Governed v2 packages, observation streams and exclusive wall-clock admission are
described in [site exceptions](../docs/runner-consumer.md#governed-site-exceptions).

For flat or column-mapped sources, scan windows compare native timestamps with
typed microsecond bounds so Iceberg/Parquet statistics can eliminate unrelated
row groups. Snapshot pinning, tenant isolation, exact duplicate checks and full
correlation lookbacks remain part of the source contract. Derived ECSpect
projections and explicit logical rule clocks retain their existing validation
paths. See [Iceberg measurements and limits](../docs/performance.md#iceberg-source-window-pruning).

`batch::prepare_catalog` automatically shares compatible fixed-window
`event_count` / `value_count` scans, including complete evidence and each member's
exact or approximate distinct policy. Unsupported shapes stay individual. Use
`plan_scans` when drafts are already prepared; authorization follows planning.
See the [catalogue contract](../docs/runner-consumer.md#automatically-plan-correlation-scans).

Compatible flat detections can explicitly share one scan with
`PreparedDetectionBatch`, retaining separate rule identities and whole-batch
completion. See the [batch consumer contract](../docs/runner-consumer.md#share-a-scan-across-detections)
for limits, authorization and the dedicated LO intent.

For an opt-in explicit-metadata Iceberg route that retains fresh catalogue and
physical-source checks, see [read bindings](../docs/iceberg-read-pin.md).

Prepared source queries retain a 512 MiB memory cap and spill aggregation at
256 MiB, leaving headroom for merging and output; a lower engine-relative spill
threshold still applies. The explicit value overrides a lower absolute profile
default; a server MAX constraint below 256 MiB refuses these prepared scans.
Deployments must allow this query policy and budget its measured memory use.
Flat discrete scalar schemas use a bounded exact
canonical-value set for duplicate validation. Float, array, document and projected
schemas keep the general exact path. See [qualification and limits](../iceberg-optim.md#full-runner-costs-and-bounded-aggregation).

## Setup

First run `python3 scripts/upstream.py prepare` from the repository root.
The core crates then come from `../local/upstream/rsigma/crates`. The pinned Antalya sources come from [`dependencies/`](dependencies/README.md).
LO/Promise and GNAP use exact Git revisions; registry versions are pinned by
`Cargo.lock`. Use the root `rust-toolchain.toml` toolchain.

From the repository root, with no existing `rsigma-dependencies`, `antalya-rs` or
other dependency sibling directories:

```sh
python3 rsigma-antalya-runner/scripts/source_bundle.py restore \
  --release rsigma-antalya-runner/dependencies --destination ../rsigma-dependencies
python3 - <<'PY'
from pathlib import Path
for name in ('antalya-rs',):
    destination = Path('..') / name
    if destination.exists() or destination.is_symlink():
        raise SystemExit(f'Destination already exists: {destination}')
for name in ('antalya-rs',):
    (Path('../rsigma-dependencies') / name).rename(Path('..') / name)
PY
cargo test --locked --manifest-path rsigma-antalya-runner/Cargo.toml --features lo-test --all-targets
```

The restore tool checks archive membership and file hashes before exposing a fresh
destination. `--release` is the tool's input-directory option; no GitHub release
is required. Do not replace existing sibling checkouts without reviewing their
contents. Add `--offline` to Cargo commands when the registry cache is populated.

## Checks

From the repository root:

```sh
cargo clippy --locked --manifest-path rsigma-antalya-runner/Cargo.toml \
  --features lo-test --all-targets --no-deps -- -D warnings
cargo fmt --manifest-path rsigma-antalya-runner/Cargo.toml \
  --package rsigma-antalya-runner --check
python3 rsigma-antalya-runner/scripts/check_adapter_boundary.py
python3 -m unittest discover -s rsigma-antalya-runner/scripts -p 'test_*.py'
```

Catalogue tests require `scripts/catalogue-test-requirements.lock`. Real-engine
checks require Docker and the pinned fixture images. Run these from the runner
directory:

```sh
python3 ../../antalya-rs/scripts/fixture.py \
  cargo test --locked --features lo-test --test live_antalya -- --ignored --test-threads=1
python3 ../../antalya-rs/scripts/fixture.py \
  python3 scripts/iceberg_fixture.py \
  cargo test --locked --test detection_batch_live -- --ignored --nocapture
RSIGMA_ICEBERG_ECSPECT=1 RSIGMA_ICEBERG_ECSPECT_NATIVE=1 \
RSIGMA_ICEBERG_NATIVE=1 RSIGMA_ICEBERG_MAPPING=1 \
RSIGMA_ICEBERG_ECSPECT_STATES=1 RSIGMA_ICEBERG_ECSPECT_ARRAYS=1 \
RSIGMA_ICEBERG_ECSPECT_NESTED=1 RSIGMA_ICEBERG_ECSPECT_MAPS=1 \
python3 ../../antalya-rs/scripts/fixture.py \
  python3 scripts/iceberg_fixture.py \
  cargo test --locked --test projected_iceberg ecspect_maps:: \
    -- --ignored --test-threads=1 --nocapture
```

Run each `projected_iceberg` test separately using its name as the filter (list
names with `cargo test --test projected_iceberg -- --list`). Run `hot_copy` and
`snapshot_plan` as separate fixture invocations with the same environment flags
and `--features lo-test`. The `output`, `execution`, `hot_copy`, `snapshot_plan`
and `live_antalya` suites require that feature; production LO support remains
enabled by default. Core SQL tests can use `--no-default-features`.
The bearer fixture has a 20-minute child deadline and retains normal query-log
flush timing; combining every live suite can exceed that deadline. `--nocapture`
retains diagnostics if the fixture terminates a test.

The default test profile uses Linux x86_64, default TLS and Cargo dev/test builds.
These functional checks do not establish production capacity, distributed owner
fencing or compatibility with an arbitrary LO workspace. Keep run-specific
qualification evidence in `local/`, outside the maintained documentation.

Aggregate output keeps integer counts and finite Float64 values as JSON numbers.
Nonfinite Float64 values use the strings `"Infinity"`, `"-Infinity"` and `"NaN"`;
they are never silently converted to JSON null. Consumers of aggregate `value`
must accept this explicit number-or-special-string representation. SQL session
thresholds suppress NaN results, while infinite results can satisfy a threshold.

## Scheduled replay qualification

This finite test combines scheduled event replay, verified frozen inventories,
source/deployment restoration and an on-disk fixture controller. It checks
late-snapshot corrections, retries and cross-interval evidence for sliding,
tumbling and session windows. It requires the disposable Antalya fixture; no
Iceberg service is needed for this filter. Choose a new evidence directory:

```sh
mkdir -p local/scheduled-replay
RSIGMA_SCHEDULE_EVIDENCE="$PWD/local/scheduled-replay/run-001" \
  python3 ../antalya-rs/scripts/fixture.py \
  cargo test --manifest-path rsigma-antalya-runner/Cargo.toml --locked \
    --test projected_iceberg scheduled_event_replay_ -- --ignored --nocapture
```

Create the evidence directory's parent first. The test records physical
inventories, query completion proofs, original contributions and journal
transitions. It does not provide a production journal or ingestion buffer.
See the [event-time replay contract](../docs/execution-contract.md#scheduled-event-time-replay).

## Per-trigger correlation alerts

Use `source::prepare_scan_events` or `data::prepare_qualified_scan_events` to
replay every root alert, including transient matches between scheduled checkpoints.
The latter retains the data qualification report. Both require a frozen source
and `ScanWindow::with_session_history`, with an origin covering the complete
replay history. Only alerts in the requested emit interval are returned.

The output includes the event timestamp/ID, aggregate `correlation_value`, and
`correlation_dispatch`. Dispatch distinguishes multiple root alerts triggered by
one event. The prepared hit profile retains it in event-anchor identity; consumers
must not deduplicate on event ID alone. Suppression and reset apply during replay,
before filtering to the emit interval. See the [backend contract](../docs/clickhouse.md#per-trigger-correlation-output).

Per-rule `rsigma.max_group_entries` is applied before thresholds and runtime
controls. Frozen event scans replay the retained history before filtering output,
so adjacent publication intervals preserve session anchors and exact contributions
after truncation. The policy is retained in the deployment's original rule bundle.

`value_count` defaults to **approx** (`DistinctMode::Hll`,
`uniqCombined64(17)`). Use `Deployment::compile_with_distinct_mode` to select
`DistinctMode::Exact`; ordinary counts remain exact. Prepared/approved requests
expose their actual mode, including estimated dependencies. Run descriptors use
version 2 for estimates or exact confirmations and version 1 for ordinary exact
outputs. The known estimate diagnostic is accepted with retained provenance;
all other conversion warnings remain refusals. Versions 1–3 of retained bundles
always restore exact mode, independently of the current default.

`deployment.prepare_exact_confirmation(&estimated, &retained_source, interval)`
prepares a full exact replay, checks deployment/rule/source/window/clock and retains
the original display column. It links the new fingerprint to the estimated request
through `confirmation_of`. The host supplies the unchanged retained source,
authorizes the new request and creates a separate logical invocation. Reusing the
old run's retained intent is rejected. This API does not freeze a mutable table or
infer a completed run from an approved query. Exact replay may add or remove
findings; it must cover the complete dependency graph, not estimated positives.
See [estimation guarantees and measurements](../docs/optimizations.md#distinct-cardinality-policy).

For structured publication, use `Deployment::compile_with_output` with
`CorrelationOutput::Events`. The mode is part of the deployment revision and is
retained alongside the distinct policy in bundle version 4. Exact bundles retain
versions 1/2 (aggregates) or 3 (events).
`Deployment::prepare` and `MatchRun` then retain dispatch identity, decode
`correlation_value`, and expose the complete contribution manifest. Event values
use Float64, including counts, as in the bounded replay evaluator. Temporal
outputs retain their kind but do not invent checkpoint `first_seen`/`last_seen`
bounds. Event schedules may split tumbling buckets and retain one history origin.

When rules declare `rsigma.timestamp_field`, source preparation extracts the
logical clock before applying correlation time bounds. Physical timestamps and
original bodies remain available; simple detections retain their physical scan
window. `SourceManifest::with_timestamp_fallback` selects `Skip`, `Evaluation`
(default: captured scan time) or `Recorded(column)` for missing dates. Recorded
clocks must be non-null DateTime/DateTime64 with precision at most six in every
source. Tagged JSON is decoded before clock extraction. Flat logical names follow
the data-contract mapping, including indexed array roots, without reading
undeclared host columns as defaults. Exact literal keys keep priority over
navigation; their retained state distinguishes absence from explicit null.

Source manifest version 8 binds the resolved priority and fallback policy.
Restoration verifies the same policy before generating SQL, including the recorded
column and any logical-to-physical path mapping. Profiles without logical clock
extraction retain their previous manifest
versions. See [timestamp semantics](../docs/clickhouse.md) for parsing and limits.

## Optional data contract gate

Use `data::prepare_qualified` to check an explicit [data contract](../rsigma-data/README.md)
and host-supplied column metadata before preparing mapped Sigma rules. It returns
both the qualification report and prepared queries, or an incompatibility report
with no queries. This gate adds no network calls and does not replace source
binding, row validation or authorization. The existing preparation APIs remain
available. Build from the repository root so the sibling `rsigma-data` package is
present as well as the prepared upstream and restored dependency bundle.

Use `data::prepare_qualified_scan` to carry a qualified JSON-text, flat-state or
version 3 tagged JSON profile into a retained hot/Iceberg source scan. Tagged
payloads may use `JSON` in hot storage and `String` in Iceberg. Each source is
validated and decoded to the same logical event before deduplication; conflicting
values under one event ID fail execution. Selected columns must still have compatible output types;
original physical schemas remain bound and checked. Required backend settings
and correlation planning defaults are kept in `PreparedSelect::settings` and
forwarded by the runner. Explicit host options can override implicit planning
defaults; conflicting explicit backend/host options remain errors.
After tagged decoding, required top-level scalar String fields use direct JSON
string extraction for text predicates. Complete event validation and runtime
type guards remain; optional, nullable, nested and array fields keep the generic
matching path.
Preparation also forwards its SQL byte ceiling to the HTTP parser, reserving the
client's fixed format suffix. The local SQL ceiling remains at most 1 MiB;
a smaller explicit parser limit is enforced before authorization, including
source prefixes. Invalid parser limits retain typed errors.

The native Iceberg fixture exercises detection and count correlation on an original
snapshot and an appended snapshot, both alone and with an overlapping hot source.
See the [tagged ingestion and export instructions](../rsigma-data/README.md#version-3-tagged-native-json).

Use `SourceSpec::mapped(database, table, version, columns, mapping)` when sources
use different physical names. The mapping's keys are canonical output names and
its values are literal input column names, including the event ID, timestamp and
tenant. Map state columns together with their values. Selection changes names
and the visible field set; it performs no type conversion or identity synthesis.
Unselected complex columns are allowed, and their original metadata remains
bound for preflight. Qualification checks the selected output types.

`with_column_mapping(mapping)` also renames outputs of an existing ECSpect
projection; its original composite event identity, tenant and timestamp must be
retained. Restored ECSpect sources still require the original projection binding.
Source manifest version 6 retains explicit mappings, including swarm, lease and
session-history settings. Sources without mappings keep their existing formats.

Set `RSIGMA_ICEBERG_MAPPING=1` alongside the fixture flags above to include the
live test with distinct hot/cold column names and restored mappings. The mapping
API alone does not add ECSpect state or nested-shape decoding.

For the Rust SDK's `ecspect-native-typed-v1` layout, use
`Projection::compile_native_contract` with its retained descriptor, exact admitted
reader schema, explicit metadata recipe and canonical contract. Use
`native::MetadataColumns` for host publication columns, or
`native::DocumentMetadata` to keep SDK files unchanged: declare the tenant, event
namespace, literal event-ID path and UTC timestamp path. Document IDs must be
nonempty strings; timestamps must be canonical UTC strings with at most six
fractional digits. Namespaced IDs use `hex(namespace):hex(id)`. It supports tagged,
JSON-text and flat/state outputs through SQL projection. Bind and restore it with
`SourceSpec::projected` and `bind_projection`; contract, schema or metadata drift
changes its identity. Original immutable-file SDK admission remains mandatory:
the analytical Parquet reader can erase list nullability. Native Parquet rule
execution, manifest restoration and recovered hot-copy fidelity are tested.
The native SDK Iceberg fixture runs eight detection/count rules against two
snapshots, with and without hot overlap, using unchanged SDK-admitted files.
`compile_native` exposes raw logical JSON and does not qualify a canonical contract.

For the retained `ecspect.parquet.v1` layout, the following adapters apply.

For scalar or homogeneous scalar-array ECSpect data, use `Projection::compile_contract(descriptor, schema_id,
&contract)` with a flat data contract. The projection reads `null_paths`,
`absent_paths` and `scalar_paths`, distinguishes absent/null ancestors, checks
selected physical scalar types and rejects inconsistent rows. It preserves
exact integers, decimal UInt64 storage and finite Float64 bits. Missing/null
states can be exposed through the contract's UInt8 state columns.

Bind it with `SourceSpec::projected` before `prepare_qualified_scan`. Restoration
requires `bind_projection` with the same descriptor and contract. Source mappings
may rename the publication metadata while preserving identity; they cannot
redirect the contract's value/state columns to other fields. SDK publication
validation and retained provenance remain host responsibilities. The older
`Projection::compile` API remains an unqualified scalar projection.

`RSIGMA_ICEBERG_ECSPECT_STATES=1` enables the scalar snapshot fixture;
`RSIGMA_ICEBERG_ECSPECT_ARRAYS=1` enables the array fixture. Array projections keep
missing/null/empty lists distinct and validate indexed null markers against
physical elements. Duplicate elements, exact integers and Float64 bits are
preserved. Without a state column, absent/null arrays are rejected instead of
being materialized as empty lists. A logical scalar wrapped by an SDK scalar-or-list descriptor is
rejected when the contract requires an array. The tests compare detection,
field references and count correlations with Rust evaluation of SDK events.
For objects and lists of objects, pass a version 3 `tagged_json_column` contract
to the same API. It reconstructs a canonical tagged String payload in SQL,
including nested presence, nullable members, typed integers and Float64 bits.
Direct projection and materialization enforce the contract's 4,096-element
array limit and 1 MiB encoded payload limit before accepting a row.
That payload can be combined with existing tagged String/JSON sources; restore
requires the same projection, and mappings cannot redirect its payload column.
`RSIGMA_ICEBERG_ECSPECT_NESTED=1` enables the nested snapshot fixture.
`RSIGMA_ICEBERG_ECSPECT_MAPS=1` enables dictionary and mixed-object fixtures.
Version 3 projects contract-declared keys from SDK dictionaries and mixed
objects, including field paths through dynamic keys. Missing keys remain
distinct from null entries. Duplicate/invalid keys, declared/extras collisions
and contradictory presence markers are rejected.

For version 3 tagged projections, the selected subtree may use objects, dictionaries, mixed objects,
homogeneous lists, positional tuples and scalar nodes. Tuple descriptors retain
fixed slots and an optional homogeneous tail. A canonical tuple selects an
exact logical length; a compatible homogeneous array accepts variable lengths.
Physical lists can supply canonical tuples with exact length checks.
Unused slots must remain empty, and missing/null positions
are checked against the sidecars. SDK-generated tuple Parquet files qualify
payloads, positional detection rules, counts and source restoration. The same
fixture passes two Iceberg snapshots with hot/cold overlap: an appended occurrence
from a new producer increments the count once. Run the Iceberg fixture with
`RSIGMA_ICEBERG_ECSPECT_TUPLES=1` and test filter `qualified_tuples_survive_`.
For conversions between lists and tuples, use
`RSIGMA_ICEBERG_ECSPECT_SEQUENCES=1` and `qualified_sequences_survive_`.
The `ecspect_tuples` test target includes a wide-descriptor budget regression.
After building it with `cargo test --test ecspect_tuples --no-run`, Linux hosts
can run `python3 scripts/check_projection_budget.py --test-binary /path/to/test-binary`
to verify its typed refusal under a child-only 256 MiB address-space limit.
Version 3 `scalar_or_array` fields preserve the cardinality of retained
`scalar_or_list` wrappers, including nested objects and lists. Scalar values
use their original sidecar pointer; list elements use indexed pointers.
Scalar-only and array-only contracts reject the other cardinality, including
singleton lists. Compatible physical scalars, lists and tuples also work with
`scalar_or_array`. Use `RSIGMA_ICEBERG_ECSPECT_CARDINALITY=1` with
`qualified_cardinality_survive_` for the corresponding snapshot fixture.
Numeric fields support `number` and checked Int64/UInt64 mappings.
Number normalizes unsigned values in signed range to Int64, preserves larger
UInt64 values, and retains Float64 bits. Range violations and float/string
coercions are refused. Integer rule constants remain exact through UInt64 maximum.
Compact scalar variants and tagged structural variants reconstruct original
values before canonical union selection. Arm hashes, inactive payloads and
presence markers are checked; ambiguous unions are refused even when the SDK
selected one physical arm. This path also handles dictionaries, mixed objects,
scalar/list wrappers and positional tuples. It reconstructs the whole retained
document, so every layout in that document must be supported. Typed trees can
be stored directly or in pools shared by unsigned policy. Reconstruction validates
physical types, node ownership, contiguous array positions, unused payloads and
exact fragment occurrence pointers. Sparse and reordered node IDs are supported.
Every pooled fragment must be used exactly once. Retained `timestamp_ns`
companions are validated with exact integer arithmetic; rules receive the
original string, including its offset and nanoseconds. Wrapper event clocks
must divide exactly into signed microseconds. Scalar/list, variant and
scalar/list-wrapper fields preserve their original cardinality and null states.
The retained SDK refuses native Iceberg export of nanosecond wrappers; use the
String timestamp layout for that path. Whole-document canonical validation is limited to depth 32, even
when the SDK admits a deeper tree; those values are refused explicitly.
Use `RSIGMA_ICEBERG_ECSPECT_VARIANTS=1` and `qualified_variants_survive_` for the
variant snapshot fixture. `RSIGMA_ICEBERG_ECSPECT_TREES=1` with
`qualified_trees_survive_` selects the shared tree snapshot fixture.
Original SDK publication admission remains required.
The existing limits of 16 path components, 64 columns and 128 KiB of projection
SQL still apply. Large presence sidecars can reach engine memory limits before
the canonical row limits. Source preflight ignores formatting whitespace between type
tokens, while preserving quoted names, type parameters and column ordering
inside nested types.

## Scheduled sessions and filters

`Schedule::with_session_history` and `DeploymentConfig::session_history` retain an
explicit history origin. Every scan includes that origin and must establish an
initial quiet gap longer than the rule's session gap. Otherwise execution refuses
an incomplete history; choose an earlier retained origin, never guess a session
start. Normal timestamp/hit and query resource limits still apply.

A session closes at `min(last_seen + gap, first_seen + timespan) + 1 microsecond`
because the rule boundaries are inclusive. For value correlations, these bounds
come from retained aggregate values; excluded inputs remain contribution
evidence without extending the bounds. Empty epochs have NULL anchors and are
not published because they have no finite closure. Only closures in the scheduled
half-open interval are published, after allowed lateness. Identity uses the
session start and grouping keys; the emission time is closure. Retained source
manifest versions 5/6 bind the history origin. Exact deployment bundles use
version 2 for session history (version 3 with per-trigger output); HLL deployments
use version 4 and retain the same history binding.
Retained hot-copy plans use version 3 and snapshot-retention plans version 2
when a session origin is present; plans without a session origin retain their
existing format. Restart and explicit backfill reuse the same interval/source contract. Late events outside the allowed-lateness
policy require host reconciliation; this is not an arrival-order streaming engine.

Validated Sigma Filters are expanded before mapping or deployment preparation.
The retained original YAML, including filter content, contributes to the revision.
Unresolved or incompatible filters fail with typed errors. No private durable
scheduler or Detect dependency is introduced.

`tests/rule_support_engine.rs` checks prepared nested queries and completed-session
publication against the pinned local engine, including truncated-history refusal.
Run it explicitly with `RSIGMA_CLICKHOUSE_LOCAL`; these checks complement
the HTTP/LO fixtures above.
