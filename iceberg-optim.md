# Iceberg execution and optimization

The runner queries retained snapshots on Antalya **26.6.8.20004**. For the
cross-engine local baseline, use the matched hot/Iceberg/Elasticsearch fixture.
The experiments below answer narrower questions about files, metadata,
batching and full runner costs. [Matched measurements](docs/performance.md#matched-hot-iceberg-and-elasticsearch) · [Laboratory commands](experimental/sql-performance/README.md)

## Maintained paths and experiments

| Area | Current behavior |
|---|---|
| Source integrity | Each scan checks source coverage, snapshot, schema and authorization. The default plan groups by event ID, collapses identical copies and refuses conflicts before rule filtering. |
| Direct source | A host can bind metadata JSON to a snapshot. On one protected data-only direct snapshot with up to one million rows, a verified proof can replace repeated event-ID aggregation. Fresh authority checks still apply. [Read bindings and proof eligibility](docs/iceberg-read-pin.md) |
| Shared scans | Compatible flat detections can be explicitly batched. The catalogue planner shares compatible fixed-window count/distinct scans with complete evidence. [Runner consumer](docs/runner-consumer.md) |
| Distinct policy | Hybrid HLL by default for `value_count`, exact on request. [Cardinality guarantees](docs/optimizations.md#distinct-cardinality-policy) |
| Physical design | File size, clustering, partitions and indexes belong to the producer/deployment. The manifest-summary helper and frequency index are experimental. [Manifest prototype](experimental/iceberg-manifest-pruning/README.md) |

## Runner scan qualification

Flat and column-mapped native timestamps keep typed microsecond bounds, tenant
filters and complete correlation lookbacks. Projected ECSpect timestamps and
logical rule clocks use their own validation paths. A selective generated scan
read one of 116 row groups while all four files remained candidates. [Source-window results](docs/performance.md#iceberg-source-window-pruning)

## Access-path audit: metrics, layout and transport

On this reader, file min/max exclusion needs both bounds and an explicit
zero null count. Missing counts retain candidates even for required columns.
`use_iceberg_partition_pruning` also controls file min/max exclusion on
unpartitioned data. Match statistics to field IDs and observed nulls.
Compare files, Parquet groups, S3 requests and bytes separately.
`read_rows` can reflect rows after Parquet filtering. [Engine questions](antalya-question.md)

### Payload retrieval and shared scans

An experimental two-stage candidate/payload lookup added work in the full-row
fixture. Pushing a rule filter ahead of canonical identity validation hid a
conflicting nonmatching duplicate. Maintained shared scans preserve the
per-rule identity and original payload or complete contribution evidence.

### Runner batch sizing

The default is 16 rules per scan, configurable up to 64. A 64-rule detection
catalogue on 65,536 events in four local-S3 files compared grouping sizes in two
fresh 4 GiB/two-CPU sessions. The individual reference ran sequentially.
Each catalogue run checked all original fields, overlapping matches and an
empty member. One warmup preceded three rotating samples per route. The table
gives median client milliseconds in A / B, including HTTP/JSON and rule dispatch.

| Predicate/window | Individual | Groups of 2 | Groups of 4 | Groups of 8 | Groups of 16 | Groups of 32 | Group of 64 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Literal, 512 events | 3567 / 3864 | 2110 / 2037 | 1292 / 1477 | 1087 / 1109 | 878 / 980 | 808 / 886 | 779 / 1003 |
| Literal, 8,192 events | 6617 / 6268 | 3809 / 4089 | 2646 / 2625 | 2281 / 2054 | 1899 / 1692 | 1789 / 1554 | 1724 / 1497 |
| Regex, 8,192 events | 6156 / 6788 | 3615 / 4259 | 2581 / 2485 | 1959 / 1931 | 1599 / 1487 | 1650 / 1427 | 1243 / 1446 |
| Dense overlap, 512 events | 3555 / 3332 | 2266 / 2068 | 1787 / 1550 | 1346 / 1203 | 1196 / 953 | 1121 / 949 | 1066 / 981 |

All 224 catalogue executions (4,064 SQL queries including warmups) passed.
Grouping 64 instead of 16 reduced Parquet group reads from four to one and
S3 read requests from 16 to four. Per-query peak memory rose from 22–39 MB to
80–103 MB. The 64-rule response was 1.59–25.85 MB of JSON. Arrow uses separate
budgets, by default 8 MiB per attempt and 4 MiB per batch. Choose the group
size against the actual result width. [Batch fixture](experimental/sql-performance/README.md#runner-batch-sizing)

## Qualified broad-scan layout

Two local sessions compared the same million events on 4 GiB and two CPUs.
The baseline packed them into 16 ID-ordered files (128 row groups).
`time256k` uses four timestamp/ID-ordered Parquet files, ZSTD and dictionary
encoding, each with one 250,000-row group. Every route returned the expected
count or complete bucket tuples. Median client milliseconds in A / B include
HTTP/JSON with filesystem caching disabled. Reproduce this particular layout
comparison with `--no-direct-count` to count generated detection rows.

| Workload | Baseline, ms A / B | `time256k`, ms A / B |
|---|---:|---:|
| Substring count | 110.00 / 92.33 | 60.64 / 49.76 |
| Event count | 158.71 / 158.51 | 90.99 / 98.55 |
| Distinct, exact | 211.94 / 189.26 | 112.30 / 105.41 |
| Distinct, approx | 211.34 / 208.44 | 101.75 / 127.40 |

All files were read in both layouts. The clustered layout reduced GETs and
HEADs from 16 of each to four, and Parquet size from 2.96 to 1.86 MB. Median
peak query memory grew from about 9–11 MB to 18–25 MB. The 38–52% latency
reduction applies to this highly compressible broad-scan fixture with local S3.

### Byte cache and reader-index boundaries

A separate four-file layout with 65,536-row target groups and a 256 MiB
filesystem cache measured 4–27% lower warm latency. Warm reads used cached bytes,
zero source bytes and zero GETs but still four HEADs. OS/metadata caches could
remain warm throughout. A 16 KiB-page control had column/offset indexes but
showed no additional reduction in groups or S3 bytes for the selected ID.
Native-written Bloom filters grew a file from 10.27 to 16.27 MB without excluding
extra groups for present or absent keys. [Reader probes](antalya-question.md#4-nested-statistics-pages-and-bloom-filters)

## Window and layout qualification

On 262,144 events in four PyArrow 20 files with complete zero-null metrics,
timestamp clustering excluded three files for a 512-event window. Reads fell
from four groups / 13.10 MB to one group / 3.29 MB, with the same eight matching
payloads. Client medians fell from 136.79 / 175.89 to 92.23 / 116.20 ms.
A 65,536-event window produced 1,024 matches and no consistent latency gain.
An empty window excluded all four files and read about 2.2 KB of metadata.

A ClickHouse-writer control supplied bounds without explicit zero-null counts.
It kept all four files, pruned 31 of 32 groups for the selective window and read
6.76 MB. The day-partition rewrite also changed file size and count. Its
exclusions appeared in the min/max counter. Partition speedup alone remains
unqualified.

## Combined million-event catalog

The 64-rule catalogue ran on 1,048,576 events, two tenants (7:1) and 16 flat
PyArrow 20 files on local S3. Two fresh 4 GiB/two-CPU sessions used identical
file bytes per layout, two warmups and five rotating measured samples. All 168
catalogue executions passed (120 measured, 48 warmups). The 8,192-event window
returned 62,651 rule/event matches. A fractional boundary crossing two clustered
files returned 3,937. Individual and grouped queries all retained native clock
bounds and valid file statistics.

Median whole-catalogue seconds in A / B include queueing, fresh host catalogue
checks, schema or physical-source checks, HTTP/JSON results and rule dispatch.

| Route | 8,192-event window | Boundary window |
|---|---:|---:|
| Interleaved, individual, concurrency 1 | 36.07 / 25.94 | 28.17 / 23.40 |
| Clustered, individual, concurrency 1 | 18.07 / 12.93 | 13.15 / 8.97 |
| Clustered, batches of 16, concurrency 1 | 4.86 / 2.91 | 2.29 / 1.57 |
| Read pins, batches of 16, concurrency 1 | 4.45 / 2.87 | 2.25 / 1.48 |
| Read pins, batches of 16, concurrency 2 | 4.33 / 2.42 | 1.44 / 0.87 |
| Read pins, batches of 16, concurrency 4 | **3.31 / 1.55** | **1.14 / 0.87** |

Median physical reads for the 8,192-event window count repeated accesses across
the whole catalogue.

| Route | File reads | Row-group reads | S3 requests, A / B | Catalogue calls, host + engine |
|---|---:|---:|---:|---:|
| Interleaved individual | 896 | 896 | 2,948 / 2,944 | 192 |
| Clustered individual | 64 | 128 | 448 / 448 | 192 |
| Clustered batches of 16 | 4 | 8 | 28 / 28 | 12 |
| Pinned batches, any tested concurrency | 4 | 8 | 12 / 12 | 4 |

The four pinned catalogue calls were fresh host checks. Pinned batches returned
28.17 MB of decoded JSON and used about 56.4 MB peak query memory per query,
versus 18.1 MB for clustered individual queries. At concurrency four the active
window maxima were 4.29 / 2.67 s on the shared host. Fixture setup, Arrow
admission/completion, downstream publication and delivery were outside this
clock. [Combined fixture](experimental/sql-performance/README.md#combined-optimizations-and-concurrent-rule-execution)

## Full runner costs and bounded aggregation

For flat discrete scalars the ordinary plan groups by event ID and uses
`groupUniqArray(2)` over the remaining canonical fields. A second distinct tuple
signals conflicting copies even for fields the rule never reads. Empty IDs
also fail. Floats, arrays, documents and projected data keep the general
`any` plus `uniqExact` path. A protected snapshot proof can remove this work
entirely on eligible repeated scans. [Full runner measurements](docs/performance.md#reusing-event-id-validation-on-a-protected-snapshot)

The runner sets an absolute 256 MiB external-aggregation threshold under its
512 MiB query cap. A lower relative threshold remains effective. The explicit
setting overrides a lower absolute profile default, while a lower server MAX
constraint refuses the request. In a spill probe, peaks were 203.4 MiB at
128 MiB and 330.8 MiB at 256 MiB. Merge, output and concurrent requests need
their own headroom. The pinned engine also reproduced incorrect NULL results
from `singleValueOrNull` under forced spill. [Engine reproducer](antalya-question.md#6-exact-single-value-state-after-external-aggregation)

The evidence encoder buffers 8 KiB before hashing/staging and enforces a
64 MiB output limit. An isolated release benchmark reduced encoding time from
32.39 to 8.59 µs for 32 contributions and 3.62 to 1.11 ms for 4,096. Published
runner measurements also include Arrow, terminal proof and finding decoding.
[Complete-evidence timings](docs/performance.md#automatic-correlation-scans-with-complete-evidence)

## Repeated scalar counts and tumbling windows

An experimental exact per-file frequency index counted a generated LSASS suffix
predicate on an authorized immutable, delete-free snapshot. Fetching the index
from S3 per query reduced median latency by 35–36% on 374 original Scenar events
and 58–59% on 917,504 replicated events. Backfill cost more than a single scan
and paid back within 16 repeated queries in each session. Individual findings
and contribution evidence still need a scan.

A separate ten-case Scenar experiment proved each snapshot fit one tumbling
bucket before cutoff. All 14 data files still had to be read. None of the ten
cases gained 10% in both sessions.
