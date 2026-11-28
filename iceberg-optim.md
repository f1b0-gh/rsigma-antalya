# Iceberg execution and optimization

This reference summarizes the maintained paths and qualified physical choices for
RSigma on Antalya **26.6.8.20004**. The [performance reference](docs/performance.md)
owns cross-backend measurements; the [laboratory](experimental/sql-performance/README.md)
provides reproduction commands. Raw reports and experimental plans belong under
ignored `local/`.

## Runner scan qualification

Flat and column-mapped sources use native timestamp bounds for Parquet pruning.
Tenant filtering, exact duplicate checks and complete correlation lookbacks still
apply. Derived ECSpect timestamps and logical rule clocks retain their own
validation paths. See [paired measurements](docs/performance.md#iceberg-source-window-pruning).

## Access-path audit: metrics, layout and transport

File bounds alone are insufficient on the pinned reader: min/max exclusion also
requires explicit zero null counts. Required columns with missing null statistics
remain candidates. Corrected writer/importer statistics and timestamp clustering
allow three of four files to be excluded in the selective fixture. Preserve field
IDs, physical types and observed null counts; do not fabricate zero counts.

`use_iceberg_partition_pruning` gates file min/max pruning on this build, including
unpartitioned files. Page-filter counters, decoded groups, read bytes and requests
measure different work. Partition rewrites also change file sizes and encoding;
a lower latency does not isolate a partition-transform gain.

A smaller remote buffer reduces selective bytes but adds requests and slows the
broader control. Page/Bloom metadata presence alone does not establish latency or
pruning benefit. Keep the qualified reader defaults until a paired test supports
a workload-specific change. See the [engine questions](antalya-question.md) for
pinned reproductions and unresolved reader behavior.

### Payload retrieval and shared scans

The maintained batch APIs share compatible flat detections and fixed-window count
correlations while retaining each rule's identities and complete contributions.
A two-stage candidate/payload lookup adds work in the measured fixture. Filtering
before canonical identity validation is refused because it can hide conflicting
duplicates. See the [consumer contract](docs/runner-consumer.md).

### Runner batch sizing

The runner keeps **16 rules per scan by default**, with an explicit supported
ceiling of **64**. This is a grouping limit, not a limit on the rule catalog.
Larger groups need compatible contexts and adequate host output budgets. The
figures below qualify flat detections; compatible correlations have a separate
shared planner. Neither path silently raises execution limits.

Two fresh sessions execute the same **64-rule catalog**, changing only the group
size. The source contains 65,536 events in four contiguous PyArrow 20 files,
with valid timestamp/null metrics. Each logical run returns all original fields
and rule matches, including overlaps and an empty member. The local Antalya/S3
fixture has 4 GiB/two CPUs; queries retain the runner's 512 MiB/two-thread limits.
One warmup and three rotating samples per route produce the following **client
median milliseconds, A / B**, including HTTP, JSON decoding and rule dispatch:

| Predicate/window | Individual | Groups of 2 | Groups of 4 | Groups of 8 | Groups of 16 | Groups of 32 | Group of 64 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Literal, 512 events | 3567 / 3864 | 2110 / 2037 | 1292 / 1477 | 1087 / 1109 | 878 / 980 | 808 / 886 | 779 / 1003 |
| Literal, 8,192 events | 6617 / 6268 | 3809 / 4089 | 2646 / 2625 | 2281 / 2054 | 1899 / 1692 | 1789 / 1554 | 1724 / 1497 |
| Regex, 8,192 events | 6156 / 6788 | 3615 / 4259 | 2581 / 2485 | 1959 / 1931 | 1599 / 1487 | 1650 / 1427 | 1243 / 1446 |
| Dense overlap, 512 events | 3555 / 3332 | 2266 / 2068 | 1787 / 1550 | 1346 / 1203 | 1196 / 953 | 1121 / 949 | 1066 / 981 |

These profiles return 3,547 / 57,482 / 25,003 / 31,248 complete rule/event rows.
Literal and regex profiles use distinct patterns; the dense profile deliberately
repeats its predicate across many rules to exercise output expansion. All **224
catalog executions (4,064 SQL queries, including warmups)** match the independent
oracle. The individual and grouped queries run sequentially: this does not compare
against an independently tuned concurrent scheduler.

Grouping by 16 reduces 64 Parquet group reads to four; grouping by 64 reduces them
to one. Between 16 and 64, S3 read requests fall from 16 to four, while query-log
peak memory rises from approximately **22–39 MB to 80–103 MB**. Literal SQL grows
from about **38 KB at 16 to 147 KB at 64**. The wider group is faster for both
broad-window profiles in both sessions, but is slightly slower for the short and
dense windows in session B. This supports an explicit wider option, not a universal
64-rule default.

The group-of-64 JSON responses range from 1.59 MB to 25.85 MB. JSON bytes are not
Arrow allocation sizes, but they illustrate why SQL latency alone cannot qualify
the default **8 MiB per-attempt / 4 MiB per-Arrow-batch** result budget. The host must
select groups and explicit bounded budgets. Real Arrow tests separately qualify
64-member dispatch, genuine rule/event identities, zero-match completion and
budget ownership on small pinned snapshots; they are not large-output throughput
measurements. Preparation, SQL export, final ordering and oracle validation are
outside the benchmark timer. No new Elasticsearch ratio follows from this test.
See the [reproduction commands](experimental/sql-performance/README.md#runner-batch-sizing).

### Transport ownership

The Rust runner already uses pooled asynchronous HTTP clients. Python session
lifecycle measurements do not justify replacing its transport. Measure Arrow
decoding, completion proof, cancellation and output budgets separately from the
data SELECT.

## Maintained paths and experiments

| Area | Current boundary |
|---|---|
| Source pruning | Native time bounds and exact retained snapshots; no rule pushdown that hides identity conflicts |
| Producer layout | Validate metrics, cluster for the declared scan clock, and choose file sizes for actual windows |
| Catalogue overhead | Explicit [read bindings](docs/iceberg-read-pin.md) retain fresh host authority and physical identity checks |
| Shared scans | Bounded compatible batches; automatic correlation planning retains complete evidence |
| Distinct state | Explicit exact or hybrid-HLL policy; see [SQL optimizations](docs/optimizations.md) |
| Persistent incremental state, external lake indexes | Experimental; no general production support claim |
| Manifest-list summary pruning | [Standalone semantic prototype](experimental/iceberg-manifest-pruning/README.md), not integrated into Antalya |

## Qualified broad-scan layout

The matched fixture has an explicit `time256k` profile: **four files ordered by
timestamp then ID**, ZSTD and dictionary encoding, with a 262,144-row group
target. Its one million events occupy four actual 250,000-row groups. The
baseline remains available as sixteen ID-ordered files with 8,192-row groups.
The generator preserves every logical field, including timestamps and nulls;
each snapshot is checked before fresh converter SQL is compiled for its binding.

Two fresh sessions compare the fixed baseline, two clustered group sizes and a
single-file clustered control. Each workload has two warmups and seven rotating
samples. Every detection count and complete correlation tuple passes its oracle;
full detection IDs and native timestamp controls are checked separately. These
are query HTTP/JSON medians on local S3 with the same 4 GiB/two-CPU engine,
two-thread/1 GiB query cap and disabled filesystem cache as the matched comparison.
This layout campaign counted the generated detection rows. Reproduce its query
shape with `run_iceberg_tuning.py --no-direct-count`.

| Workload | Baseline, ms A / B | `time256k`, ms A / B |
|---|---:|---:|
| Substring count | 110.00 / 92.33 | 60.64 / 49.76 |
| Event count | 158.71 / 158.51 | 90.99 / 98.55 |
| Distinct, exact | 211.94 / 189.26 | 112.30 / 105.41 |
| Distinct, approx | 211.34 / 208.44 | 101.75 / 127.40 |

The reductions are **38–52%** across these paired measurements. All files are
still read for broad scans: this gain is not time pruning. Files fall from
16 to 4, row groups from 128 to 4, and stored Parquet data from **2.96 to 1.86 MB**.
The four-file access path uses four GETs and four HEADs instead of sixteen of
each. Fewer groups, compact encoding and fewer object requests reduce actual
work; overlapping timers do not provide an additive decomposition of the gain.
Median per-query peak memory rises from approximately **9–11 MB to 18–25 MB**;
the query cap remains 1 GiB. Preparation and storage costs are retained separately
from query timing.

The laboratory also covers one/4/16/64-file layouts, larger groups, small pages,
Snappy, dictionary-off encoding and reader settings. A single large file does
not consistently beat four clustered files. Codec/dictionary changes, PREWHERE
disabling, block sizing, range/prefetch options and fixed footer reads do not
establish a general replacement for reader defaults. The 64 KiB footer candidate
is compared directly with the original baseline and the same clustered layout
without that setting; its detection gain does not repeat in both sessions.
Keep defaults in the matched comparison.

This is a **scoped physical profile**, not a new RSigma SQL algorithm or a
universal production file size. The repeated fixture is unusually compressible;
point-ID access, wide payloads, disordered arrivals, selective windows and
compaction/write costs can favor different layouts. The native ECSpect clustering
API is qualified separately and is not silently reconfigured by this harness.
The default laboratory profile remains `baseline`; reproduce the selected
comparison explicitly with `--layout time256k`.

### Byte cache and reader-index boundaries

A separate paired control on the four-file clustered layout with a **65,536-row
group target** uses a bounded 256 MiB filesystem cache. Warm-cache median gains range from
**4% to 27%** across workloads/sessions. Verified warm reads have cached bytes,
zero source bytes and zero GETs, but still four HEADs. Cold reads must fill from
source; cache-off samples must bypass cache buffers. Full matching IDs and the
append-only old/new/old snapshot check also pass. These gains are not combined
with the larger-group profile or inserted into the README comparison.

Metadata and OS caches may remain warm in the cold byte-cache control. This
does not qualify remote-S3 latency, arbitrary cache capacity, mutable objects,
retention, deletes or authorization changes. The remaining HEAD and index-reader
questions are recorded in [antalya-question.md](antalya-question.md).

The 16 KiB-page profile has verified column and offset indexes, but the selective
ID control shows no independent reduction in groups, decoding tasks or S3 bytes
when toggling their reader settings. Native-written Bloom presence/absence is
also verified from footers. Numeric, typed numeric and string equality controls
read the same fifteen groups through Iceberg and direct Parquet with Bloom
pruning on and off; one group is excluded by ordinary bounds. The absent key
does not obtain further exclusions. The extended Bloom file costs **16.27 MB
versus 10.27 MB** without filters. No Bloom or page-index speedup is promoted from
these controls; the concrete compatibility questions remain with Antalya.

## Combined million-event catalog

The combined profile measures **1,048,576 stored events in 16 files**, a fixed
64-rule detection catalog, two tenants (7:1), fractional timestamps and complete
original payloads. Rules include overlapping and empty matches, substring and
regex predicates, and four dense predicates. Every grouping must execute every
rule exactly once, including the empty rule. This is a larger synthetic
qualification, not a replay of the original event corpus.

Both starting and optimized routes use native time bounds and valid file
statistics. The changes below isolate layout, groups of 16, explicit metadata
read pins and then concurrent requests. Each request retains a fresh host
catalogue observation and a schema or physical-source check. SQL is exported
directly for the admitted relation, without query-text substitution.

Two fresh sequential sessions use byte-identical flat PyArrow 20 files, local S3
and Antalya 26.6.8.20004 at **4 GiB / two CPUs**. Data queries keep the runner's
512 MiB/two-thread/30-second limits; source checks keep 64 MiB/one thread/one second
and 65 result rows. The 8,192-event window produces **62,651 rule/event matches**
from 7,168 tenant-A events. The boundary window spans two clustered files and
produces **3,937 matches**; its fractional endpoints exclude the first occupied
second's event and include the last one's. Both are selective windows, not full
scans of all stored events.

Whole-catalog client median **seconds, sessions A / B**, including source checks,
queueing, SELECT HTTP/JSON decoding and rule dispatch:

| Route | 8,192-event window | Boundary window |
|---|---:|---:|
| Interleaved, individual, concurrency 1 | 36.07 / 25.94 | 28.17 / 23.40 |
| Clustered, individual, concurrency 1 | 18.07 / 12.93 | 13.15 / 8.97 |
| Clustered, batches of 16, concurrency 1 | 4.86 / 2.91 | 2.29 / 1.57 |
| Read pins, batches of 16, concurrency 1 | 4.45 / 2.87 | 2.25 / 1.48 |
| Read pins, batches of 16, concurrency 2 | 4.33 / 2.42 | 1.44 / 0.87 |
| Read pins, batches of 16, concurrency 4 | **3.31 / 1.55** | **1.14 / 0.87** |

Each route has two warmups and five rotating measured samples per session and
window. All **168 full-catalog executions** pass the independent output oracle
and query-counter gates: 120 measured executions and 48 warmups. Per-request
service and queue times, SQL/settings, file hashes, raw samples, preparation costs
and cleanup receipts remain in ignored local evidence.

For the 8,192-event window, median physical work across the whole catalog is:

| Route | File reads | Row-group reads | S3 requests, A / B | Catalogue calls, host + engine |
|---|---:|---:|---:|---:|
| Interleaved individual | 896 | 896 | 2,948 / 2,944 | 192 |
| Clustered individual | 64 | 128 | 448 / 448 | 192 |
| Clustered batches of 16 | 4 | 8 | 28 / 28 | 12 |
| Pinned batches, any tested concurrency | 4 | 8 | 12 / 12 | 4 |

These are repeated reads across queries, not counts of unique source files. S3
totals include guard and SELECT activity. The four retained catalogue calls in
the pinned route are fresh host checks; engine catalogue calls are zero. The
interleaved layout also groups tenant/equality values by ID modulo, allowing two
tenant-B-only files to be excluded; this measures the complete layout change,
not timestamp ordering alone. All 16 paths, record counts and exact timestamp/null
metrics are verified against the generated files before timing.

The main gain is eliminating repeated scans. Read pins reduce metadata work but
provide only a small additional median latency gain in several series; their
earlier tiny-fixture speedup does not multiply through the full catalog. Four
concurrent batches help the larger output window, while the boundary medians in
session B are effectively equal at concurrency two and four. No global concurrency
or read-pin default is changed from these measurements.

The active-window batched responses contain about **28.17 MB of decoded SELECT
JSON**. Median per-query peak memory is about **56.4 MB** on the pinned route,
versus 18.1 MB for clustered individual queries; these are per-query peaks, not
total process memory at concurrency four. Guard memory and logical read bytes
are recorded separately. Avoid interpreting summed concurrent server times as
elapsed wall time.

The host is shared and unpinned: sampled CPU PSI `avg10` spans **25.65–73.32%** in
A and **5.78–56.41%** in B. Active-window concurrency-four sample maxima are
**4.29 / 2.67 s**, compared with medians of 3.31 / 1.55 s. With five samples,
nearest-rank p95 is the maximum, not a production tail estimate. Timings establish
this fixture's behavior, not a dedicated-host latency guarantee.

Preparation, oracle normalization/checks, Rust Arrow admission/completion,
correlations, triage, alert-envelope serialization and delivery to PostgreSQL or
Elasticsearch are outside these clocks. The native nested ECSpect writer remains
separately qualified; this combined profile uses flat PyArrow statistics/layout.
This is not a new Elasticsearch comparison or end-to-end pipeline throughput
claim. See the [reproduction command](experimental/sql-performance/README.md#combined-optimizations-and-concurrent-rule-execution).

## Window and layout qualification

Two fresh 4 GiB/two-CPU sessions check the current runner-generated detection
query on 262,144 events,
four source files and complete payload output: a 512-event selective window
(eight matches), a 65,536-event window (1,024 matches), and an empty window.
Statistics are inspected before querying; counters determine actual elimination.
With PyArrow 20 and complete zero-null metrics, clustering the same events by the
scan timestamp allows three files to be excluded and reduces the selective read
from four row groups / 13.10 MB to one row group / 3.29 MB. An empty window
excludes all four files and reads about 2.2 KB of metadata. Selective median
latency falls from 136.79 / 175.89 ms to 92.23 / 116.20 ms. The broad window does
not show a consistent latency gain, despite fewer bytes: 353.41 / 400.49 ms
interleaved versus 343.85 / 432.96 ms clustered.

The raw ClickHouse-writer control has timestamp bounds but lacks explicit
zero-null counts: it excludes no files, prunes 31 of 32 row groups and still reads
6.76 MB for the selective window. Its empty window reads about 4.20 MB despite
reading no row groups. This control must not be confused with an already qualified
producer supplying the complete statistics contract.

The day-partition route rewrites the data into seven smaller files and reads
about 0.28 MB for the selective window. Its observed exclusions are reported as
min/max pruning, with a zero partition-pruning counter. This measures a combined
rewrite/layout change, not an isolated partition switch. For selective windows, target timestamp clustering and
require complete file metrics; choose partition/file sizes for
the actual window distribution. No global partition or reader-knob default is
promoted from these local-S3 diagnostics. Setup, file rewriting and durable
publication are outside query timings; all returned payload rows are verified.

## Full runner costs and bounded aggregation

For flat discrete scalar fields, the prepared query groups by event ID and stores
up to two distinct tuples of the remaining canonical fields in `groupUniqArray(2)`.
One tuple supplies the accepted row. A second tuple signals conflicting copies,
including differences in fields the rules never read. The query reconstructs
the row with its grouping key and checks for conflicts and empty IDs before
exposing any field, including the ID alone. Float/NaN, arrays, documents and
projected schemas use `any` plus `uniqExact` validation.

On the million-event, three-rule fixture, storing the ID only in the grouping key
reduced compressed aggregation spill by 23–24% across the hot and direct Iceberg
session medians. Both implementations read one million rows and returned the same
2,931 findings and 93,750 contributions. Hot peak memory rose slightly in both
sessions. The read path and spill threshold stayed the same.

External aggregation starts at 256 MiB under the unchanged 512 MiB query cap;
a lower engine-relative threshold still applies. This explicit query policy
overrides lower absolute profile defaults: a 128 MiB default becomes 256 MiB,
while a server MAX constraint of 128 MiB refuses the request. These behaviours
are checked on the pinned engine. The separate spill diagnostic observed peaks
of 203.4 MiB at 128 MiB versus 330.8 MiB at 256 MiB; deployments with stricter
profiles must account for this compatibility requirement. The runner does not
silently discover or relax server constraints. This leaves headroom for merge
and output but is not a process-RSS or arbitrary-workload guarantee. The owned
4 GiB/two-CPU fixture qualifies one and two simultaneous queries. Larger source
windows, wider canonical rows and production concurrency need separate capacity
checks. The engine-relative default alone exceeded the query cap before spilling.

Evidence encoding coalesces serde writes in an 8 KiB buffer before SHA-256 and
staging. Complete canonical bytes, digest, the 64 MiB output limit, typed I/O
errors and partial-output discard remain unchanged. It neither flushes the
caller's writer nor retries a failed write during destruction. A reversed-order
release microbenchmark repeats the byte/digest checks: a 32-contribution manifest
falls from 32.39 to 8.59 µs (73.5% less time); 4,096 contributions fall from 3.62
to 1.11 ms. Full-runner encoding includes additional envelope work and host
contention; these isolated savings must not be applied to the whole query.

On the million-event full-runner qualification, the Iceberg data SELECT falls
from 5.67 / 6.56 to 3.02 / 3.39 s across two sessions, with 47–49% less data-query
CPU and identical complete results. The main remaining wall-time cost is terminal
proof publication, not Parquet decoding. See the [phase measurements and logging
diagnostic](docs/performance.md#automatic-correlation-scans-with-complete-evidence).

The tempting `singleValueOrNull` alternative is excluded: on the pinned engine,
forced external aggregation changes valid single-value groups into NULL results.
See [the engine reproduction](antalya-question.md#6-exact-single-value-state-after-external-aggregation).

## Repeated scalar counts and tumbling windows

On an immutable snapshot, exact per-file value frequencies can answer a scalar
count over a bounded String field. The experiment admitted the authorized
full snapshot and verified file identities, digest, schema, value coverage and
absence of deletes. It applied the generated LSASS suffix predicate to the
observed values with their exact frequencies. Fetching the index from S3 on
every query reduced median latency 35–36% over 374 original process-access
events from ten Scenar captures and 58–59% over 917,504 replicated events.
Both paid back a backfill within 16 repeated queries in each of two sessions.
Building for one query cost more than a scan in every cohort. This measurement
covers scalar counts only. The runner still scans for individual findings
and their contributing events.

For the tumbling-window experiment, proving a snapshot fits one time bucket
and precedes the cutoff left all 14 data files to read. Across ten qualifying
Scenar cases, none reduced client latency by 10% in both sessions. The runner
retains ordinary window SQL on these layouts.

## Reproduction entry points

- [Runner-generated snapshot benchmark and missing-statistics control](experimental/sql-performance/README.md#runner-generated-iceberg-scans).
- [Experimental opportunity probes](experimental/sql-performance/README.md#coverage).
- [Standard RSigma/pySigma benchmark](tests/performance/README.md).
- [Runner setup and functional checks](rsigma-antalya-runner/README.md).
- [Current optimization eligibility and distinct policy](docs/optimizations.md).

Use new output directories under ignored `local/`. Preserve the pinned upstream
workflow and dependency boundaries. The consumer still owns finding publication,
including any triage stage and the chosen PostgreSQL or Elasticsearch destination;
scan optimization does not move that responsibility into the runner.

## Qualification limits

These are finite local-object-store cohorts, often with warm caches and a shared
host. They do not establish remote-S3 latency, production tails, arbitrary
partition evolution, delete-file support or automatic layout installation.
Compare routes only with identical inputs, complete outputs, expected refusals
and resource caps. Count-only probes cannot replace full finding/evidence checks.
Keep preparation, query, completion-proof and alert-delivery clocks separate.
