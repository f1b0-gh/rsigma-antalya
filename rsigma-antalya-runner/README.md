# RSigma Antalya runner

The runner executes bounded Sigma queries on sealed MergeTree tables and retained
Iceberg snapshots. It checks source bindings, deduplicates overlapping occurrences
before matching, and returns verified results and contribution evidence. The host
owns source retention, authorization, scheduling, retries and publication. The
crate has its own Cargo workspace and no Detect dependency.

## Setup

From the repository root, reconstruct RSigma and restore the verified Antalya
client into a fresh sibling directory. Use the repository's Rust toolchain.
Use unused paths for both `../rsigma-dependencies` and `../antalya-rs`.

```sh
python3 scripts/upstream.py prepare
python3 rsigma-antalya-runner/scripts/source_bundle.py restore \
  --release rsigma-antalya-runner/dependencies --destination ../rsigma-dependencies
python3 - <<'PYTHON'
from pathlib import Path
target = Path('../antalya-rs')
if target.exists() or target.is_symlink():
    raise SystemExit(f'Destination exists: {target}')
Path('../rsigma-dependencies/antalya-rs').rename(target)
PYTHON
cargo test --locked --manifest-path rsigma-antalya-runner/Cargo.toml --features lo-test --all-targets
```

The restore command checks file membership and hashes before publishing the
directory. Cargo pins Git and registry dependencies. Defaults enable TLS and LO.
Use `--no-default-features` for core SQL and `--offline` with a populated cache.
[Build dependencies](dependencies/README.md)

## Checks

Run these from the repository root. Install the runner's
`scripts/catalogue-test-requirements.lock` in the Python environment for catalogue tests.

```sh
cargo clippy --locked --manifest-path rsigma-antalya-runner/Cargo.toml \
  --features lo-test --all-targets --no-deps -- -D warnings
cargo fmt --manifest-path rsigma-antalya-runner/Cargo.toml \
  --package rsigma-antalya-runner --check
python3 rsigma-antalya-runner/scripts/check_adapter_boundary.py
python3 -m unittest discover -s rsigma-antalya-runner/scripts -p 'test_*.py'
```

Run live checks from `rsigma-antalya-runner/` with Docker and the fixture images.

```sh
python3 ../../antalya-rs/scripts/fixture.py \
  cargo test --locked --features lo-test --test live_antalya -- --ignored --test-threads=1
python3 ../../antalya-rs/scripts/fixture.py python3 scripts/iceberg_fixture.py \
  cargo test --locked --test detection_batch_live -- --ignored --nocapture
RSIGMA_ICEBERG_ECSPECT_MAPS=1 \
  python3 ../../antalya-rs/scripts/fixture.py python3 scripts/iceberg_fixture.py \
  cargo test --locked --test projected_iceberg ecspect_maps:: -- --ignored --test-threads=1 --nocapture
```

List cases with `cargo test --test projected_iceberg -- --list` and select the
fixture flag named by each case in its `#[ignore]` attribute. For example,
use `RSIGMA_ICEBERG_ECSPECT_TUPLES=1` for `qualified_tuples_survive_` or
`RSIGMA_ICEBERG_MAPPING=1` for differing hot/cold column names. Run one
projected case per fixture invocation to stay within the 20-minute child deadline. `output`, `execution`, `hot_copy`,
`snapshot_plan` and `live_antalya` require `lo-test`. For local engine coverage,
use `rule_support_engine` with the executable in `RSIGMA_CLICKHOUSE_LOCAL` and
the mounts specified by the selected test.

## Preparing scans

Prepare against the retained tenant, exact source schemas, selected snapshot and
complete rule lookback. Source SQL uses a 512 MiB memory limit and an absolute
256 MiB group-by spill threshold. A lower relative threshold can trigger spill
earlier. A server maximum below the requested absolute setting refuses the scan.
Native bounds on flat and column-mapped timestamps allow Parquet pruning.
Iceberg reads also bind the PREWHERE setting required by the pinned engine.
[Read bindings and uniqueness proofs](../docs/iceberg-read-pin.md)

`batch::prepare_catalog` groups compatible tumbling count correlations.
`PreparedDetectionBatch` explicitly groups compatible flat detections. Authorize
each final physical request, retain its recovery receipt before dispatch and
drain verified results before acknowledging a run, including a zero-match run.
[Batch limits, recovery and governed execution](../docs/runner-consumer.md)

## Per-trigger correlation alerts

Use `source::prepare_scan_events` or `data::prepare_qualified_scan_events`
with a frozen source and `ScanWindow::with_session_history`. For structured
publication compile a deployment with `CorrelationOutput::Events`. Replay starts
at the complete history origin, applies group limits, suppression and reset, then
emits alerts in the requested interval. Keep the timestamp, event ID and
`correlation_dispatch` to distinguish multiple alerts from one event.
`MatchRun` retains dispatch identity, the Float64 `correlation_value` and the
complete contribution manifest. Aggregate output keeps integer counts and finite
floats as JSON numbers and emits nonfinite values as the strings `"Infinity"`,
`"-Infinity"` and `"NaN"`. [Backend output contract](../docs/clickhouse.md#per-trigger-correlation-output)

`value_count` defaults to HLL (`uniqCombined64(17)`). Select
`DistinctMode::Exact` with `Deployment::compile_with_distinct_mode` for exact
counts. To confirm an estimate, call `prepare_exact_confirmation` with the
approved request, original frozen source and interval. This replays the full
dependency graph and links the new request through `confirmation_of`. Authorize
it under a separate logical invocation. A confirmation can add or remove findings.
Ordinary counts are exact. Retained deployment bundle versions 1–3 restore exact
mode, version 4 carries the distinct policy and version 5 retains governed packages.
[Accuracy and reporting](../docs/optimizations.md#distinct-cardinality-policy)

Rules declaring `rsigma.timestamp_field` extract the logical clock before
correlation bounds. `SourceManifest::with_timestamp_fallback` selects `Skip`,
`Evaluation` (captured scan time) or `Recorded(column)`. A recorded clock needs
a non-null DateTime or DateTime64 column with at most six fractional digits in
every source. Tagged decoding and literal field mappings apply before extraction.
Simple detections use the physical scan window. For original event bytes,
use `Deployment::prepare_with_originals` with a separately retained non-null
String column in every source. [Timestamp semantics](../docs/clickhouse.md)

## Optional data contract gate

`data::prepare_qualified` checks a contract against host-supplied column metadata
and returns a report with executable drafts, or a typed incompatibility. For
hot/Iceberg scans use `prepare_qualified_scan` to bind physical sources and
validate rows before deduplication. A tagged logical event can use hot `JSON`
and cold `String` carriers. Conflicting copies of one identity fail the scan.
Retain the effective prepared settings. The query SQL ceiling is 1 MiB or a
smaller parser limit, accounting for the transport suffix.
[Contract formats and validation](../rsigma-data/README.md)

| Source layout | Binding and admission |
| --- | --- |
| Different physical column names | `SourceSpec::mapped` maps canonical outputs to literal inputs, including ID, timestamp, tenant and state columns. All selected types must agree. The complete physical schema stays bound. |
| Exact metadata selection | `SourceManifest::with_row_selection` pins a digest and equality predicates. `with_row_selections` accepts 2–8 distinct scopes. Version 9 manifests apply the selection before identity checks. The host authorizes it. Mappings, projections, swarm, leases, session history and array/JSON columns are outside this profile. |
| Rust SDK `ecspect-native-typed-v1` | `Projection::compile_native_contract` binds the descriptor, exact reader schema, contract and metadata recipe. Supply host publication columns or a tenant, namespace, document ID and UTC timestamp path. Document IDs are nonempty strings, namespaced as `hex(namespace):hex(id)`, with clocks at microsecond precision or coarser. Validate each original immutable file with the SDK because analytical readers can erase list nullability. [Native fixtures](tests/fixtures/ecspect-native/README.md) |
| Retained SDK `ecspect.parquet.v1` | `Projection::compile_contract` uses a flat contract for scalars and homogeneous scalar arrays or a V3 tagged contract for nested structures. Presence sidecars distinguish missing, null and empty values. Bind with `SourceSpec::projected`, restore with `bind_projection` and the same descriptor and contract. Mappings may rename publication metadata while preserving identity and contracted values. |

Tagged projections validate declared dictionary keys, tuple lengths and tails,
scalar/list cardinality, numeric ranges, variant arm ambiguity and tree/pool
ownership. Retained timestamp companions preserve the original string and
nanoseconds. Event clocks must divide exactly into microseconds. The retained SDK
requires string timestamps for Iceberg export. Whole-document validation has a
depth limit of 32, with 4,096 array elements and 1 MiB of encoded payload.
Projection limits are 16 path components, 64 columns and 128 KiB of SQL.
[Timestamp fixtures](tests/fixtures/ecspect-timestamps/README.md) ·
[Tuple budget check](tests/fixtures/ecspect-tuples/README.md) ·
[Variant cases](tests/fixtures/ecspect-variants/README.md) · [Tree cases](tests/fixtures/ecspect-trees/README.md)

## Scheduled sessions and filters

Set `Schedule::with_session_history` and `DeploymentConfig::session_history` to a
retained origin covering an initial quiet gap longer than the session gap. A
short history is refused. A session closes at
`min(last_seen + gap, first_seen + timespan) + 1 microsecond`. Value correlations
derive bounds from retained aggregate values. Empty epochs have no publishable
closure. The half-open publication interval contains the closure, and identity
uses the session start and group keys. Sigma Filters expand before mapping, and
the original rule and filter bytes bind the deployment revision.
[Scheduling and late corrections](../docs/execution-contract.md#scheduled-event-time-replay)

## Scheduled replay qualification

From the repository root choose a fresh evidence directory under an existing
parent. This filter uses the disposable Antalya service and a fixture journal.

```sh
mkdir -p local/scheduled-replay
RSIGMA_SCHEDULE_EVIDENCE="$PWD/local/scheduled-replay/run-001" \
  python3 ../antalya-rs/scripts/fixture.py \
  cargo test --manifest-path rsigma-antalya-runner/Cargo.toml --locked \
    --test projected_iceberg scheduled_event_replay_ -- --ignored --nocapture
```
