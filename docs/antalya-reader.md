# Antalya reader observations

These controls apply to Antalya `26.6.8.20004` on the pinned Iceberg fixtures. [Pinned engine source](https://github.com/Altinity/ClickHouse/tree/bc7f520bc366fac69d3ff7323fecc35197a9b2c6) · [Reproduction harness](qualification/sql-performance.md)

## Repeated REST catalogue resolution

With a five-second metadata TTL, `DataLakeCatalog` still made one REST
table-metadata request per query. Old/new/old snapshot reads were correct.
Removing the catalogue entry produced `UNKNOWN_TABLE` (code 60) for both cached
and fresh queries.

Direct `IcebergS3` with an explicit metadata path and snapshot ID eliminated the
engine REST request and preserved file exclusions. The host still authenticates
and checks the original catalogue route on each request. Two independently
pinned aliases created by schema inference coexisted. Dropping the newer alias
preserved the older result and all checked source-object hashes. Explicit-column
`CREATE TABLE ... AS` refused an existing path (code 57), and `MODIFY SETTING`
returned code 48. [Runner read binding](iceberg-read-pin.md)

## Manifest-list partition summaries

Avro partition summaries on the pinned fixture could exclude two of four
data manifests for the test window. The reader opened all four. Its
`ManifestFileCacheKey` does not retain the summaries, and the iterator opens
the manifest before applying the file predicate. The standalone
fixture covers time identity/hour/day transforms and conservative fallback.
[Predicate and fixture](qualification/iceberg-manifest-pruning.md)

## Partition pruning versus file min/max counters

An hour-partition rewrite preserved pre-epoch outputs and reduced narrow
read volume. Exclusions appeared in the file min/max counter, while the
partition-pruned counter remained zero. The rewrite also changed file sizes
and counts. [Layout controls](iceberg-optim.md#window-and-layout-qualification)

## Nested statistics, pages and Bloom filters

Imported Rust/ECSpect files retained qualified nested integer bounds.
Narrow/crossing/broad windows read one/two/four of four files with identical
complete rows. A separate native-writer control verified actual Bloom bytes in every predicate
column chunk. Of one million permuted even keys, 42 was present and 43 absent
inside the bounds. Both Iceberg and direct Parquet reads kept 15 of 16 groups
with Bloom pruning on or off, for numeric and fixed-width string predicates.
The file grew from 10.27 to 16.27 MB. A 16 KiB-page control likewise verified
column/offset indexes but showed equal groups, decoding tasks and S3 bytes.
[Reader and Bloom controls](qualification/sql-performance.md#iceberg-layout-reader-and-cache-qualification)

## Small-file setup and filesystem-cache HEAD requests

A broad direct read issued one GET and one HEAD per file on both the 16-file
and four-file layouts. On a warm filesystem cache the latter issued zero GETs,
read zero source bytes and still made four HEADs.

## Exact single-value state after external aggregation

Each group below contains one non-null tuple. The pinned image returns
`100000` instead of the expected `0`. Changing only
`max_bytes_before_external_group_by` to `0` restores the expected result.

```sql
SELECT countIf(isNull(v))
FROM (
    SELECT singleValueOrNull(
        tuple(toNullable(toString(number)), toNullable(toInt64(number)))
    ) AS v
    FROM numbers(100000)
    GROUP BY number
)
SETTINGS max_threads = 2, max_memory_usage = 536870912,
    group_by_two_level_threshold = 1000, max_block_size = 8192,
    max_bytes_before_external_group_by = 1048576,
    max_bytes_ratio_before_external_group_by = 0;
```

The runner uses bounded exact tuple comparison for eligible scalar schemas.
[Canonical aggregation](iceberg-optim.md#full-runner-costs-and-bounded-aggregation)

## Spill threshold versus the per-query memory ceiling

With a 4 GiB/two-CPU server, a million-event scan at
`max_memory_usage=536870912`, default relative threshold `0.5` and absolute
threshold `0` failed in `AggregatingTransform` at 512.33 MiB. Failed-query
counters recorded no external aggregation. The runner sets a 256 MiB absolute threshold under its
512 MiB query cap. [Spill and concurrency constraints](iceberg-optim.md#full-runner-costs-and-bounded-aggregation)

## Response completion versus query-log publication

The runner accepts a result only after a query-log terminal record matches its
query ID, nonce and principal. With a 7,500 ms publication interval, a targeted
`SYSTEM FLUSH LOGS query_log` immediately after Arrow EOF could succeed before
the terminal record was observable. A one-second publication interval reduced median direct-Iceberg proof
wait from 7.65 to 0.61 s for one client. Combined new-part and merge output rose
16% across the tested workloads. [Paired completion measurements](performance.md#time-to-confirmed-completion)

## Iceberg equality deletes and automatic PREWHERE

A seven-row Iceberg v2 table contains two negative `Signed` values at timestamp
1,000,000 µs. An equality delete removes one of them. On the pinned snapshot
the following query should return `(1000000, 1)`.

```sql
SELECT toUnixTimestamp64Micro(`@timestamp`) AS t, count()
FROM events
WHERE Signed < 0 AND t <= 1000000
GROUP BY t
```

Automatic PREWHERE fails in `ReadFromObjectStorage` with code 10
(`NOT_FOUND_COLUMN_IN_BLOCK`) for the timestamp expression.
`SETTINGS optimize_move_to_prewhere=0` returns the correct group and permits
the surviving ID to be read. [Live regression and exporter](qualification/sql-performance.md#runner-generated-iceberg-scans)

## Row-read limits on direct Iceberg

A 131,072-row, four-file snapshot returned all 2,048 matching events as bucket
counts under `max_rows_to_read=32` and `read_overflow_mode=throw`. Query-log
`read_rows` was 2,048 with automatic PREWHERE and 131,072 with it disabled.
MergeTree refused the same limit with code 158 (`TOO_MANY_ROWS`). [Runner implications](iceberg-read-pin.md)
