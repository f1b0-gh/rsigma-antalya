# ECSpect native Parquet statistics

This portable patch targets the unversioned `ecspect-next` staging checkout.
`baseline.json` records the original writer, corrected files and Cargo.lock
hashes; it is not an RSigma upstream patch and is not applied by bootstrap.

The writer enables chunk statistics for nonrepeated Boolean, Int32, Int64 and
UTF-8 leaves of the admitted Arrow schema. UTF-8 statistics are enabled only when every non-null value in that physical
column of the batch is at most 64 bytes; otherwise that column has no statistics.
This avoids Parquet's unbounded fallback for unincrementable Unicode prefixes. Lists, floating-point and decimal leaves remain disabled pending
reader/importer qualification. Null counts come from Arrow/Parquet encoding;
no null-count metadata is fabricated. Layout, field IDs, row order, encoding
and canonical roundtrip behavior remain unchanged.

Validate the baseline hashes and the absence of the two new files before applying
with `patch -p1 --dry-run` and then `patch -p1` in the ECSpect checkout. The patch
contains integration tests for exact SDK roundtrips, observed null counts,
numeric bounds, bounded UTF-8 statistics and conservative omission of long text and repeated-leaf exclusions.
Run the SDK analytics tests and Clippy after applying it.

The ignored `export_statistics_fixture` test exports four actual writer files
for the RSigma `run_producer_statistics.py` importer qualification. It requires
`ECSPECT_STATS_OUTPUT` to name a new owned output directory. This diagnostic
checks complete logical rows and physical file pruning; it is not a producer
throughput or general Sigma benchmark.

From the patched ECSpect root, with an owned scratch directory already created:

```sh
ECSPECT_TEST_RUN="$PWD/local/stats-test" \
ECSPECT_STATS_OUTPUT="$PWD/local/producer-files" \
cargo test --locked --offline -p ecspect-sdk-core --features analytics \
  --test native_parquet_statistics -- --ignored --exact export_statistics_fixture
```

The complete SDK suite additionally requires `ECSPECT_NATIVE_CATALOGUE` to name
the native catalogue root for selected-projection integration tests.

## Explicit clustering

Apply `0002-bounded-time-clustering.patch` **after** the statistics patch.
`clustering-baseline.json` records the required intermediate writer hash, new
files and final hashes. As with the first patch, check hashes and use a dry run
before applying; do not overwrite a changed staging checkout.

`parquet_native::clustering::ClusteringPolicy` produces a permutation of immutable
row indices grouped into files. Supply event microseconds from the host's
qualified clock mapping, separately for each source/tenant. Sorting is by time
then original ordinal, preserving repeated timestamps and all late rows. Optional
epoch-aligned time bands use signed floor division, including before 1970.

```rust
use ecspect_sdk_core::parquet_native::clustering::{ClusterError, ClusteringPolicy};

fn example(event_micros: &[i64]) -> Result<Vec<Vec<usize>>, ClusterError> {
    let layout = ClusteringPolicy::new(4096, Some(3_600_000_000))?
        .plan(event_micros)?;
    Ok(layout.files().map(|indices| indices.to_vec()).collect())
}
```

For each returned slice, pass the corresponding original documents to the existing
`ParquetDataset::write`. Validate all documents and commit the resulting files
atomically using the host's Iceberg publication workflow. The plan itself performs
no I/O, validation, clock conversion or catalogue mutation. It never substitutes
key hints for statistics: the native writer records bounds from actual values.
The original write API continues to preserve input order.

Limits are 65,536 input rows, 1–4,096 rows per file (the writer's existing ceiling),
and 1,024 files per plan. Empty input produces no files; invalid policies and
oversized plans return typed errors before a plan is returned. These are bounded
SDK batches, not a recommended production Iceberg file size. The host must handle
later compaction, overlapping late batches, byte sizing and retention explicitly.
There is no automatic producer-wide sort or partition default.

`native_parquet_clustering` checks complete native SDK roundtrips and observed
bounds for 1,024 shuffled rows. To export both arrival-order and clustered files
for the Iceberg diagnostic, set `ECSPECT_CLUSTER_OUTPUT` to a new owned directory
and run that test with analytics enabled. The clustered files are at the directory
root; the unchanged-order control is in `arrival/`. This is a functional/file-access
qualification, not an ingestion throughput measurement.
