# Explicit Iceberg read bindings

## Choosing a read path

- **Direct snapshot read (`IcebergS3`).** Use this for routine Sigma detections
  and correlations, retries, and historical replay. The host explicitly configures
  a `catalog::read_pin::ReadPin` for a retained snapshot. Antalya then uses its
  fixed metadata JSON location for schema and data queries.
- **REST catalogue read (`DataLakeCatalog`).** Use this for an ad hoc query by
  logical table name (such as `logs.events`), or when the host has no direct
  binding and wants Antalya to resolve that name on each query. A runner
  execution on this route still specifies its selected snapshot.

The catalogue also serves both workflows. For a new acquisition the host can
look up the current snapshot and persist that choice. On every runner attempt,
including direct reads, the runner checks the table and retained snapshot
against the trusted REST route with current credentials. Retries and replays
restore the recorded selection. SQL is prepared against the chosen table before
approval. [Direct and REST catalogue timings](performance.md#iceberg-catalogue-overhead)

Keep each binding until all its users finish. Use the generated schema-inference
DDL: `CREATE TABLE ... AS` copies column declarations and is not an equivalent
way to create a read alias. That schema-copy form refuses an existing Iceberg path
on the qualified build; it does not establish a general concurrency restriction.

## Equality deletes

Antalya 26.6.8.20004 can lose a timestamp expression when it moves a predicate
to PREWHERE while reading Iceberg v2 equality deletes. A runner scan containing
an Iceberg source binds `optimize_move_to_prewhere=0` before approval, alongside
the selected snapshot. This covers direct reads, catalogue reads, and mixed
hot/Iceberg queries, including replay. At preparation time the manifest records
the snapshot identity but carries no verified delete inventory. A hot-only
scan uses the engine's configured PREWHERE policy. The setting applies to the
data query, and the SQL still contains its native time bounds. For standalone
SQL generation against these Iceberg tables, pass the ClickHouse backend option
`-O settings=optimize_move_to_prewhere=0`. [Engine reproducer](../antalya-question.md#9-iceberg-equality-deletes-and-automatic-prewhere)

On a four-file, 131,072-row fixture with an equality delete, the corrected
direct Iceberg aggregate took a median 112 ms for the selective time range
and 106 ms for the full range. Both ranges failed with the engine default.
On the clean snapshot, the selective query read one
Parquet row group and made four S3 GETs under both policies. ClickHouse reported
79 read rows with automatic PREWHERE and 8,192 with it disabled. Use row-group
and byte counters alongside `read_rows` when assessing physical I/O. In this
fixture both Iceberg queries returned their full results even with
`max_rows_to_read=32` and `read_overflow_mode=throw`. A MergeTree control
refused the same limit. Deployments relying on a hard row ceiling should
qualify it on their actual reader.

## Host workflow

1. Select the logical Iceberg table UUID and snapshot, retain the snapshot, and
   persist the original acquisition intent. A read pin does not acquire retention.
2. Configure a `CatalogTarget` whose database/table identify the intended physical
   read alias and whose URL points to the original trusted REST table route.
   Prepare a pin with `Catalogs::prepare_read_pin(database, table, collection,
   table_uuid, snapshot_id)`. This makes a fresh authenticated, bounded GET.
3. Persist `pin.to_json()` in the host's accepted run record. Provision an immutable
   host-owned named collection whose URL resolves `pin.table_location()` on the
   correct trusted object store. Keep credentials in that collection.
4. Execute `pin.create_table_sql()` with `iceberg_snapshot_id=pin.snapshot_id()`
   under the host's DDL authority. The statement uses an explicit physical UUID
   and metadata path, and fails if the alias already exists. The runner does not
   execute this DDL. Keep both the table and named collection immutable for the run.
5. Attach the original pin with `CatalogTarget::with_read_pin`, then construct
   `Catalogs` and `Runner::with_catalogs`. Build the ordinary `SourceSpec::Iceberg`
   against the read alias, using the **logical Iceberg UUID** and selected snapshot,
   together with its qualified schema. The pin's physical UUID is a separate
   identity used to detect table replacement.
6. On restart, use `ReadPin::restore` on the original accepted bytes. Do not select
   a new head or recreate/replace the read table implicitly. Release objects only
   after the host's run and publication/retention obligations have ended.

The lower-level `ReadPin::from_observation` accepts an observation whose authenticity
is already established by the host. Serialized pins and observation bytes are
configuration/evidence, never authorization grants.

The qualification keeps two generated read aliases at the same root, pinned to
independent metadata objects and snapshots. Old/new/old reads return exactly
1,024/2,048/1,024 fixture rows. Dropping the newer alias preserves the older alias's
result and all checked source-object hashes. The restriction observed for
schema-copy DDL is therefore not a concurrent-pin restriction.

## Reusing event-ID validation

By default, each scan groups rows by event ID so identical events count once and
conflicting copies raise an error. A host that runs several rule bundles over
one immutable direct snapshot can pay for an exact uniqueness check once and
let eligible scans skip that grouping.

1. Implement `source::identity::ProtectedSnapshot` for a storage guard. Bind it
   to the exact `ReadPin`. Read the manifest list and manifests, verify that the
   snapshot has only data files, and sum the live files' record counts. Protect
   the metadata JSON, manifest list, manifests, data files, read alias and named
   collection from replacement or deletion for as long as a remote read can
   still run. This includes cancellation, loss of the client and process restart.
2. Call `SnapshotIdentityProof::prepare` with the source, authenticated Antalya
   client, endpoint, issuer authorization, intended reader principal, catalogue
   and guard. The runner checks the catalogue head, schema and delete totals.
   Journal the returned check's `recovery_receipt()` with the guard before
   calling `issue()`. That call counts all visible rows, invalid IDs and exact
   distinct IDs on the pin and waits for confirmed query completion.
   A proof requires the manifest count to match the complete query result and
   every row to have a distinct nonempty ID. Issuance accepts up to 1,000,000
   rows. A row policy that hides rows fails the count comparison. `Ok(None)`
   leaves ordinary planning available.
3. Pass the proof to `SourceManifest::with_checked_identity` before preparing
   the rules for approval. It applies to a single direct source with a native
   `String` event ID. A catalogue read, mixed-source scan or unsupported mapping
   keeps the ordinary plan. Reuse is bound to the same catalogue URL, Antalya
   endpoint and reader principal. The reader still needs current authorization for
   each run. The runner rechecks the head when selecting the plan and during
   `Runner::prepare`. A newer head at that second check rejects the approved
   plan, even if the original snapshot remains readable. Prepare and authorize
   a new plan in that case. The proof lives in memory and must be obtained
   again after restart.

## Checks and limits

Every attempt still observes the original REST route with current credentials.
It requires the same logical UUID, a retained snapshot, unchanged table location,
and the original metadata pointer either as current metadata or in `metadata-log`.
A later commit is allowed while those conditions hold. An expired pointer, missing
snapshot, removed table or unsuccessful authenticated request refuses the attempt.
There is no cross-attempt authorization cache or silent fallback to another head.

Under the same authorized Antalya destination and principal, the runner checks the
physical table UUID, exact `IcebergS3` engine definition and complete expected
schema before preparing the data request. The canonical engine rendering is
qualified on the pinned build; a different rendering after an upgrade refuses
until requalified. Checks are bounded observations, not a transaction that locks
objects throughout later reads.

The host must retain the selected metadata JSON object **as well as** the snapshot
and referenced objects. A snapshot tag alone does not necessarily retain an old
metadata JSON file. The host also controls named-collection contents, physical DDL,
object immutability and permissions for the run. The runner cannot infer that a
collection's endpoint is the correct storage authority, and a configuration
record cannot make mutable host resources immutable.

The current pin profile accepts bounded ASCII identifiers and unencoded `s3://`
locations with a `metadata/*.json` pointer below the table root. Unsupported paths,
traversal, credential-bearing URLs and unknown serialized fields are refused.
Pins are at most 8 KiB; REST documents retain the catalogue's existing 256 KiB limit.
No credential value is embedded in the generated DDL or saved pin.

## Qualification

To exercise event-ID validation through the Rust runner, start in
`rsigma-antalya-runner/` with Docker and a Python environment containing
PyIceberg 0.10, PyArrow and boto3. The live test runs both plans through
completion, decodes findings and compares their contribution evidence.

```sh
cargo test --release --locked --no-default-features --test correlation_batch_live --no-run
RSIGMA_CORRELATION_BENCH_ROWS=1000000 python3 ../../antalya-rs/scripts/fixture.py \
  python3 ../experimental/sql-performance/runner_fixture_4g.py \
  python3 scripts/iceberg_fixture.py \
  python3 tests/correlation_batch_live/identity_fixture.py \
  cargo test --release --locked --no-default-features --test correlation_batch_live \
    -- --exact identity::verified_snapshot_identity --ignored --nocapture
```

`tests/read_pin.rs` covers bounded parsing, original-record restoration, metadata
history, snapshot/source drift and physical-definition checks. The execution
fixture exercises repeated fresh catalogue observations and refusal before data
execution. `run_iceberg_read_pin.py` uses a pin exported by the Rust code and real
ECSpect files on the pinned engine, checking complete logical rows, schema, physical
identity, file access and engine catalogue requests.

This laboratory measures fresh REST, schema and data HTTP calls; it does not time
LO scheduling, authorization admission or completion receipts. It is not a general
Sigma/Elasticsearch benchmark. See [the optimization inventory](../iceberg-optim.md)
and [questions for Antalya](../antalya-question.md) for measured scope and unresolved
engine guarantees. Manifest-summary pruning remains an upstream reader limitation;
this route does not implement it.
