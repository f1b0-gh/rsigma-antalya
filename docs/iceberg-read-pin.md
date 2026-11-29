# Explicit Iceberg read bindings

## Choosing a read path

A direct `IcebergS3` read uses a host-provisioned alias for the exact metadata
JSON object and snapshot in a `catalog::read_pin::ReadPin`. Use it for repeated
scans or replay against a retained selection. A `DataLakeCatalog` read resolves
the table by logical name on each query and still specifies the selected
snapshot. Both routes require current authorization. The runner checks the
trusted REST table route on every attempt. [Read path measurements](performance.md#iceberg-catalogue-overhead)

## Equality deletes

On Antalya 26.6.8.20004, automatic PREWHERE movement can lose a timestamp
expression when scanning Iceberg v2 equality deletes. Every runner scan with
an Iceberg source, including mixed hot/cold scans, binds
`optimize_move_to_prewhere=0` and `iceberg_snapshot_id` before approval. The
manifest has no verified delete inventory at preparation. Hot-only scans use
the engine setting. For standalone SQL use the backend option
`-O settings=optimize_move_to_prewhere=0`. On the qualified fixture the Iceberg
reader also returned results beyond `max_rows_to_read` with throw mode. Qualify
any required hard row ceiling on the installed reader. [Reproducer and counters](../antalya-question.md#9-iceberg-equality-deletes-and-automatic-prewhere)

## Host workflow

1. Select and retain the logical Iceberg table UUID, snapshot and original
   acquisition intent. Retain the metadata JSON, manifests and referenced
   objects as well as the snapshot. A tag alone need not retain the metadata JSON.
2. Configure a `CatalogTarget` for the intended physical alias and trusted
   original REST table URL. Call `Catalogs::prepare_read_pin(database, table,
   collection, table_uuid, snapshot_id)` for a fresh authenticated, bounded GET.
   Use `ReadPin::from_observation` only with a host-authenticated observation.
3. Persist `pin.to_json()`. Provision an immutable named collection for
   `pin.table_location()` on the correct trusted object store. Keep its
   credentials in the collection.
4. Under host DDL authority execute `pin.create_table_sql()` with
   `iceberg_snapshot_id=pin.snapshot_id()`. The generated schema-inference DDL
   supplies an explicit physical UUID and metadata pointer and requires an unused
   alias. The schema-copy form `CREATE TABLE ... AS` has different semantics.
5. Attach `CatalogTarget::with_read_pin`, then use `Runner::with_catalogs`.
   Construct a `SourceSpec` for the alias with `SourceVersion::Iceberg`, its
   logical table UUID, selected snapshot ID and expected columns.
6. Restore the accepted bytes with `ReadPin::restore` after restart. Preserve
   the alias, collection, object permissions and immutable files until all
   reads, reconciliation and publication obligations finish.

## Reusing event-ID validation

Ordinary scans group by event ID, deduplicate identical rows and reject
conflicting copies. For repeated scans of one immutable direct snapshot, the host
can obtain an exact uniqueness proof for eligible flat queries.

1. Implement `source::identity::ProtectedSnapshot` for a guard bound to the
   exact read pin. Check the manifest list and manifests for distinct live Parquet data
   files with no delete entries, sum their records and protect every referenced object,
   alias and named collection against replacement or deletion. The protection
   must outlive any possible remote read, including cancellation and process loss.
2. Call `SnapshotIdentityProof::prepare` with the source, authenticated client,
   endpoint, issuer authorization, intended reader principal, catalogue and guard.
   Journal the check's `recovery_receipt()` before `issue()`. The verified query
   counts visible rows, invalid IDs and exact distinct IDs. The count must match
   the manifest, all IDs must be distinct nonempty strings and the bound is
   1,000,000 rows. `Ok(None)` permits ordinary scan planning.
3. Pass the proof to `SourceManifest::with_checked_identity` before query
   preparation and approval. Reuse is scoped to the exact endpoint, catalogue,
   principal and a single compatible direct source with native `String` IDs.
   Each attempt needs current authority. The head is rechecked at planning and
   during `Runner::prepare`. A change after approval requires a new plan and
   authorization. Reissue the in-memory proof after restart.

## Checks and limits

Every attempt requires the same logical UUID, retained snapshot, table location
and metadata pointer, either current or in `metadata-log`. Later commits are
permitted while these conditions hold (the uniqueness proof above additionally
requires the same head). Under the authorized Antalya endpoint/principal, the
runner verifies the physical UUID, canonical `IcebergS3` engine definition and
complete expected schema. Engine-rendering changes require requalification.
These checks observe mutable resources. The host guarantees their immutability
and retention during the read.

Pins accept bounded ASCII identifiers, unencoded `s3://` locations and a
`metadata/*.json` pointer under the table root. Pins are limited to 8 KiB, REST
documents to 256 KiB. Credential-bearing paths, traversal, unknown fields and
fallback to a new head are refused.

## Optional substring file pruning

Build the runner with `--features iceberg-wildcard` to attach a per-field Puffin
n-gram index. Authenticate the producer's `AsciiCoverage` against the retained
table UUID, snapshot, sequence number, Iceberg field ID and physical column name.
Its listed paths must identify the corresponding immutable objects in Antalya's
virtual `_path` column. The producer must certify every non-null value in each
covered file as ASCII. Keep files containing Unicode and files of unknown coverage
in the scan. [Producer and coverage format](../experimental/iceberg-wildcard/README.md)

Pass the trusted coverage and bounded Puffin bytes to
`AuthenticatedFileIndex::from_ascii_coverage`. On `Ok(Some(index))`, attach it
with `SourceManifest::with_wildcard_index(Arc::new(index))` and prepare the
ordinary scan. A missing sidecar, a rejected binding or a decoding error permits
the host to continue using the manifest without that index. Global event-ID
validation still reads the full protected snapshot. Each guarded scan requires
the independent reader-bound identity proof described above. Restore both
capabilities from trusted host inputs before reusing the optimization on replay.

The planner admits one detection whose complete compiled condition is a single
positive, case-insensitive `contains` on a direct `String` or `Nullable(String)`
column. The literal must be printable ASCII and contain no wildcard or pattern
escape. The default compiler quotes names such as `process.name`. For names it
emits bare, the planner admits `E`, `User`, `Message`, `CommandLine`, `Image`,
`host`, `url`, `event_id` and `process_name`, in any letter case. Other conditions,
filtered collections, projected or mapped sources, a physical column named
`_path`, and oversized guards use the ordinary scan. The guard excludes only
covered files proved negative. All rows in the remaining files still pass
through the original Sigma predicate, tenant restriction and time bounds.

## Qualification

From `rsigma-antalya-runner/`, use Docker and Python with PyIceberg 0.10,
PyArrow and boto3. The live test compares complete findings and contribution
evidence from ordinary and proof-backed scans.

```sh
cargo test --release --locked --no-default-features --test correlation_batch_live --no-run
RSIGMA_CORRELATION_BENCH_ROWS=1000000 python3 ../../antalya-rs/scripts/fixture.py \
  python3 ../experimental/sql-performance/runner_fixture_4g.py \
  python3 scripts/iceberg_fixture.py \
  python3 tests/correlation_batch_live/identity_fixture.py \
  cargo test --release --locked --no-default-features --test correlation_batch_live \
    -- --exact identity::verified_snapshot_identity --ignored --nocapture
```

For the guarded detection check, use the same fixture chain with
`RSIGMA_ICEBERG_WILDCARD=1` and `RSIGMA_CORRELATION_BENCH_ROWS=1024`. Add
`--features iceberg-wildcard` to the Cargo command and select
`--exact identity::wildcard::guarded_detection_preserves_occurrences`. The
fixture checks every returned event ID across a covered negative file, a mixed
candidate file and an uncovered file containing Unicode.

The runner's `read_pin` tests cover restoration, metadata history, schema drift
and physical table replacement. The separate lab checks direct and REST reads,
catalogue requests and file access, independently of LO dispatch and scheduling.
[Read-pin lab](../experimental/sql-performance/run_iceberg_read_pin.py) ·
[Optimization inventory](../iceberg-optim.md)
