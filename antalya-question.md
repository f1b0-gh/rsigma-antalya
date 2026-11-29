# Antalya reader and aggregation questions

These observations concern retained Iceberg snapshots on Antalya
`26.6.8.20004`, image
`altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf`.
The open questions identify where the runner needs a documented engine
guarantee. [Pinned Antalya source](https://github.com/Altinity/ClickHouse/tree/bc7f520bc366fac69d3ff7323fecc35197a9b2c6) · [Reproduction harness](experimental/sql-performance/README.md)

## 1. Repeated REST catalogue resolution

With a five-second metadata TTL, `DataLakeCatalog` still made one REST
table-metadata request per query. Old/new/old snapshot reads were correct.
Removing the catalogue entry produced `UNKNOWN_TABLE` (code 60) for both cached
and fresh queries. Is a per-query lookup part of the authority contract? Can
a reader reuse a verified metadata location on a retained snapshot?

Direct `IcebergS3` with an explicit metadata path and snapshot ID eliminated the
engine REST request and preserved file exclusions. The host still authenticates
and checks the original catalogue route on each request. Two independently
pinned aliases created by schema inference coexisted. Dropping the newer alias
preserved the older result and all checked source-object hashes. Explicit-column
`CREATE TABLE ... AS` refused an existing path (code 57), and `MODIFY SETTING`
returned code 48. What read-only DDL and object-retention guarantees apply to
rotation, metadata-log expiry and a missing metadata object after inference?
[Runner read binding](docs/iceberg-read-pin.md)

## 2. Manifest-list partition summaries

Avro partition summaries on the pinned fixture could exclude two of four
data manifests for the test window. The reader opened all four. Its
`ManifestFileCacheKey` does not retain the summaries, and the iterator opens
the manifest before applying the file predicate. Is there a supported path to
use manifest-list bounds before opening the manifest? Which counters distinguish
considered, opened and pruned manifests, including cache hits? The standalone
fixture covers time identity/hour/day transforms and conservative fallback.
[Predicate and fixture](experimental/iceberg-manifest-pruning/README.md)

## 3. Partition pruning versus file min/max counters

An hour-partition rewrite preserved pre-epoch outputs and reduced narrow
read volume. Exclusions appeared in the file min/max counter, while the
partition-pruned counter remained zero. The rewrite also changed file sizes
and counts. Which plans or counters identify hour/day partition projection
independently of file min/max exclusion? [Layout controls](iceberg-optim.md#window-and-layout-qualification)

## 4. Nested statistics, pages and Bloom filters

Imported Rust/ECSpect files retained qualified nested integer bounds.
Narrow/crossing/broad windows read one/two/four of four files with identical
complete rows. Which field-ID, nested-leaf and logical-type combinations support
independent page or Bloom exclusion on this build?

A separate native-writer control verified actual Bloom bytes in every predicate
column chunk. Of one million permuted even keys, 42 was present and 43 absent
inside the bounds. Both Iceberg and direct Parquet reads kept 15 of 16 groups
with Bloom pruning on or off, for numeric and fixed-width string predicates.
The file grew from 10.27 to 16.27 MB. A 16 KiB-page control likewise verified
column/offset indexes but showed equal groups, decoding tasks and S3 bytes.
Which settings, counters and predicate forms demonstrate independent exclusion?
Can omitted explicit zero-null counts affect eligibility?
[Reader and Bloom controls](experimental/sql-performance/README.md#iceberg-layout-reader-and-cache-qualification)

## 5. Small-file setup and filesystem-cache HEAD requests

A broad direct read issued one GET and one HEAD per file on both the 16-file
and four-file layouts. On a warm filesystem cache the latter issued zero GETs,
read zero source bytes and still made four HEADs. Can the reader use the
manifest's file sizes to eliminate HEADs for immutable objects? Which checks
are required for object version, cache validation and authority?

## 6. Exact single-value state after external aggregation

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

Does serialization or merge of spilled aggregate state cause this result?
The runner uses bounded exact tuple comparison for eligible scalar schemas.
[Canonical aggregation](iceberg-optim.md#full-runner-costs-and-bounded-aggregation)

## 7. Spill threshold versus the per-query memory ceiling

With a 4 GiB/two-CPU server, a million-event scan at
`max_memory_usage=536870912`, default relative threshold `0.5` and absolute
threshold `0` failed in `AggregatingTransform` at 512.33 MiB. Failed-query
counters recorded no external aggregation. Which memory limit determines the
relative threshold? The runner sets a 256 MiB absolute threshold under its
512 MiB query cap. [Spill and concurrency constraints](iceberg-optim.md#full-runner-costs-and-bounded-aggregation)

## 8. Response completion versus query-log publication

The runner accepts a result only after a query-log terminal record matches its
query ID, nonce and principal. With a 7,500 ms publication interval, a targeted
`SYSTEM FLUSH LOGS query_log` immediately after Arrow EOF could succeed before
the terminal record was observable. Can EOF precede enqueueing `QueryFinish`?
Which bounded observation or re-flush policy covers this sequence for streamed
responses? A one-second publication interval reduced median direct-Iceberg proof
wait from 7.65 to 0.61 s for one client. Combined new-part and merge output rose
16% across the tested workloads. [Paired completion measurements](docs/performance.md#time-to-confirmed-completion)

## 9. Iceberg equality deletes and automatic PREWHERE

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
the surviving ID to be read. Is a narrower setting or engine fix available?
[Live regression and exporter](experimental/sql-performance/README.md#runner-generated-iceberg-scans)

## 10. Which row-read limits are enforced by the direct Iceberg reader?

A 131,072-row, four-file snapshot returned all 2,048 matching events as bucket
counts under `max_rows_to_read=32` and `read_overflow_mode=throw`. Query-log
`read_rows` was 2,048 with automatic PREWHERE and 131,072 with it disabled.
MergeTree refused the same limit with code 158 (`TOO_MANY_ROWS`). Which
accounting point and limit apply to `IcebergS3`? [Runner implications](docs/iceberg-read-pin.md)
