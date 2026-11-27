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
