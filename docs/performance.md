# Performance comparison

Current measurements use **hot MergeTree**, Antalya **26.6.8.20004**,
Elasticsearch **9.5.6**, pySigma **1.5.1**, ClickHouse backend **1.1.1** and
Elasticsearch backend **2.1.1**. They do not measure Iceberg, Antalya swarm or
end-to-end runner throughput.

The [staged harness](../experimental/sql-performance/README.md#staged-hot-promotion-checks)
compares the maintained converter with its preceding qualified numeric version.
The staged cohort uses 1.5 GiB per service and exercises ClickHouse's automatic
low-memory mode. It must not be treated as the normal-memory engine baseline.
Two fresh service sessions cover 0, 10k, 100k and 1M events, plus eight-event
identity controls. Each series has two warmups and seven rotating samples;
every execution must match its oracle. Exact SQL/settings, source and binary
hashes, plans, read counters, raw samples, preparation/storage costs and service
cleanup receipts stay in ignored local evidence. Conversion is outside query
clocks; the [standard harness](../tests/performance/README.md) measures it separately.

## Matched comparison at 4 GiB

Two additional fresh service sessions give **each engine 4 GiB and two CPUs**;
Elasticsearch uses a 2 GiB heap. Antalya retains two query threads and the 1 GiB
query cap. Both sessions confirm actual allocator decay of 5,000 ms. The logical
fixture hashes and admitted SQL/settings are identical to the constrained cohort.
Eight-event identity controls precede the one-million-event measurements. All
42 series / 294 measured samples pass exact output admission, with two warmups
and seven rotating samples per series.

Reference MergeTree ordered by occurrence ID, no text index; client wall median
milliseconds, session A / B, including HTTP and decoding:

| Case | RSigma | Native witness | pySigma CH | ES\|QL | Lucene |
|---|---:|---:|---:|---:|---:|
| contains | 74.71 / 53.84 | — | 124.74 / 92.97 | 95.51 / 73.74 | 38.82 / 35.27 |
| cased | 40.13 / 28.51 | — | — | — | — |
| regex | 62.91 / 54.03 | — | 57.38 / 50.79 | — | — |
| empty_string | 51.19 / 37.40 | — | 49.34 / 46.54 | 80.43 / 61.93 | 18.68 / 17.04 |
| numeric_mixed_list | 42.34 / 32.53 | — | 34.03 / 26.69 | 71.11 / 60.87 | 28.71 / 31.37 |
| count | 163.12 / 168.43 | 119.53 / 135.23 | — | 148.05 / 141.18 | — |
| distinct | 230.06 / 253.63 | 152.47 / 160.59 | — | 159.89 / 157.40 | — |


Detection queries return counts; correlations return complete bucket/group/count
triples. Native witnesses are valid for this fixture's unique events and complete
buckets; they are not general correlation rewrites. Both cohorts use a shared,
unpinned host and post-ingestion warmups, not a dedicated throughput environment.
The much smaller correlation gap here changes the interpretation of the
constrained results below. It does not remove the distinct-aggregation overhead,
establish a universal engine ranking, or qualify Iceberg.

## Memory-policy diagnostic

The pinned engine logs `Low memory system detected (1.50 GiB). Setting
dirty_decay_ms=0`. Actual allocator statistics confirm zero arena decay, despite
the configured 5,000 ms default. This causes immediate page reclamation; the
[upstream memory worker](https://github.com/ClickHouse/ClickHouse/blob/master/src/Common/MemoryWorker.cpp)
applies this policy below 4 GiB. The pinned image's logs and allocator statistics
are the direct evidence for this cohort.

A separate one-part, one-million-event native count probe keeps the same query,
two query threads and 1 GiB query limit. Each condition has two warmups and seven
exact-oracle samples. Values are server medians; they are not Elasticsearch
comparison timings.

| Service condition | Server ms | User CPU ms | System CPU ms | Minor page faults |
|---|---:|---:|---:|---:|
| 1.5 GiB, default policy | 428 | 163.7 | 236.4 | 32,436 |
| 4 GiB, default policy | 119 | 132.3 | 15.4 | 1,099 |
| 4 GiB, forced immediate purge | 267 | 151.7 | 205.6 | 32,465 |

Restoring immediate purge at 4 GiB restores high system CPU and page faults.
This identifies a substantial allocator-policy cost; shared-host scheduling and
parallel execution prevent attributing every latency difference to it. Disabling
profiler sampling did not improve the earlier probe, and smaller query blocks
were slower. No allocator override is promoted. Retaining pages trades latency
for memory and requires a separate deployment memory budget.

## Remaining generated-SQL cost

A separate 4 GiB, one-part expression probe verifies complete outputs for seven
variants, two warmups and seven rotating samples each. Current count takes
133 ms server median; replacing only its bucket expression takes 118 ms.
Current distinct takes 168 ms; retaining its physical Int64 aggregate value
takes 155 ms. Native witnesses take 100 / 108 ms respectively. These values
belong to this separate probe, not the matched Elasticsearch table.

The rewrites explain only part of the gap. Bucket user CPU changes little while
scheduler wait also changes, so that latency gain needs replication. Native-value
distinct reduces user CPU more clearly. The fixture admits these rewrites, but
arbitrary timestamps, mixed canonical values and source drift still require
semantic qualification. No such rewrite is promoted from this probe. Removing
CTEs, guards or SELECT * by text inspection alone is not a performance proof:
the analyzer can fold expressions and prune columns.

## Generated SQL under the constrained memory profile

One million events, client wall **median milliseconds, session A / session B**,
including HTTP and decoding. The reference table is ordered by occurrence ID,
without a text index. Qualified RSigma receives observed numeric and scalar
column types. Detection timings return counts; correlation timings return complete
bucket/group/count triples. These are not full alert/evidence delivery timings.

| Case | Preceding RSigma | Current RSigma | pySigma CH | ES\|QL | Lucene |
|---|---:|---:|---:|---:|---:|
| contains | 187.65 / 170.65 | 147.49 / 133.34 | 222.05 / 192.82 | 50.62 / 44.18 | 18.46 / 20.97 |
| cased | 107.54 / 103.97 | 83.93 / 87.30 | — | — | — |
| regex | 147.74 / 158.46 | 126.88 / 133.30 | 129.05 / 133.73 | — | — |
| empty_string | 110.68 / 99.04 | 93.99 / 79.05 | 90.12 / 78.26 | 54.64 / 36.19 | 13.81 / 10.85 |
| numeric_mixed_list | 129.33 / 119.90 | 57.17 / 56.16 | 53.41 / 52.35 | 40.00 / 33.66 | 17.73 / 13.88 |
| count | 730.06 / 654.02 | 582.68 / 534.29 | — | 148.39 / 130.35 | — |
| distinct | 866.70 / 847.20 | 680.57 / 655.98 | — | 123.78 / 115.34 | — |

The current path specializes supported scalar text and correlation-key rendering,
and exact integral floating literals in integer equality lists. Generic conversion
without source metadata retains its existing behavior. The experiment also measures
an intermediate scalar-only emitter and group-only qualification, so independent
changes can be inspected without multiplying their speed ratios.

Native `count()` and `uniqExact()` were already present. Handwritten native queries
remain diagnostic witnesses for this fixture's unique events and complete buckets;
they do not replace general window or chain semantics. Native count medians are
430.28 / 427.66 ms; native distinct
medians are 427.57 / 455.04 ms.

## Inverted text indexes

ClickHouse has [inverted text indexes](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/textindexes).
On the pinned engine, the preceding `position()` predicate and string-conversion
wrappers hid the indexed expression. Qualified plain `contains` now emits escaped
`LIKE` with an identity cast that the analyzer can remove. This preserves exact
substring semantics and exposes an index on `lowerUTF8(E)`; no token-only
replacement is used. The converter does not create indexes.

The isolated profile gives both engines identical `id`, `Value` and `E` values.
ClickHouse uses `TYPE text(tokenizer=ngrams(3))`; Elasticsearch uses keyword fields
with a lowercase multifield, as in the pinned pySigma harness. This is not an
Elasticsearch `wildcard`-field benchmark. Rare substring matches one event;
common substring matches about 40%. Unique-text controls append the occurrence ID
without changing selectivity. Every ClickHouse variant first verifies all matching
identities; timed queries return counts. Index-off explicitly disables skipping
indexes and direct reads from the text index.

Staged **1.5 GiB** cohort, one million events, median milliseconds A / B:

| Data and predicate | RSigma index off | RSigma index on | ES\|QL | Lucene |
|---|---:|---:|---:|---:|
| Repeated text, rare substring | 237.70 / 243.60 | 27.07 / 26.16 | 37.26 / 29.69 | 11.85 / 9.40 |
| Repeated text, common substring | 295.13 / 257.02 | 278.05 / 265.29 | 48.34 / 44.88 | 22.80 / 17.72 |
| Unique text, rare substring | 363.34 / 319.29 | 35.10 / 28.87 | 77.95 / 60.67 | 53.47 / 56.99 |
| Unique text, common substring | 343.44 / 342.18 | 357.98 / 343.83 | 134.70 / 118.32 | 142.64 / 142.76 |

Plans establish actual text-index selection for the rare generated predicate:
one of 123 granules, with 8,192 rows read instead of one million in both sessions.
The scalar-only intermediate remains an explicit control for the expression that
hid the index. Index use, selected marks, candidate selectivity and latency are
separate measurements: a broad match can use an index without becoming faster.
Build/mutation time and index bytes are charged separately, not hidden in a
query-only speedup. The numeric Bloom probe is a different index mechanism.

## Physical and execution profiles

The following one-million-event probes use their own schemas and outputs; their
absolute timings must not be compared with the preceding count-search table.
Values are median milliseconds, A / B, in the staged **1.5 GiB** cohort.

| Workload | Variant | Time |
|---|---|---:|
| Selective tenant/source/time, full payload | occurrence_order | 796.38 / 803.77 |
| Selective tenant/source/time, full payload | source_time_order | 55.45 / 52.46 |
| Selective tenant/source/time, full payload | prewhere | 97.36 / 98.02 |
| Selective tenant/source/time, full payload | projection | 34.06 / 28.91 |
| Four rules, full occurrence/rule/payload output | separate | 455.92 / 394.43 |
| Four rules, full occurrence/rule/payload output | shared | 217.20 / 193.31 |
| Immutable complete buckets | fresh | 434.53 / 388.51 |
| Immutable complete buckets | cached | 29.06 / 22.79 |
| Append-once complete buckets | fresh | 456.12 / 416.92 |
| Append-once complete buckets | maintained | 27.58 / 30.48 |

Ordering, projection and PREWHERE controls return the same original IDs and wide
payloads. Projection use is disabled in the other variants. Layout controls
disable automatic PREWHERE; the explicit PREWHERE gain is not a comparison with
ClickHouse's default automatic plan. Stored Unicode
normalization is measured separately, retaining original and case-sensitive fields.
These profiles remain experimental: synthetic filters do not select a production
ordering key, and shared scans still lack a general maintained batch interface.

Preaggregation is valid only for the admitted immutable/append-once profile.
Replaying an occurrence makes the prototype count three events where canonical
fresh evaluation counts two. General incremental promotion is therefore refused.
A separate late-insert control updates live state correctly, but previously
published alerts need an update policy. Explicit active-window reads exclude
expired buckets; physical state still needs a retention policy.

## Admission and limits

Non-equivalent reference routes never enter timing tables. In this cohort,
pySigma CH admits an extra case-sensitive value and lacks the correlation bucket;
Elasticsearch routes refuse `cased` and fail the regex oracle; Lucene cannot emit
these bucketed correlations. ES\|QL passes the complete fixed buckets here, which
does not establish arbitrary sliding-window equivalence. The broader standard
fixture retains 63/76 route/case combinations; its 19 generic SQL/settings/warnings
remain byte-identical. See the [functional support matrix](rule-support.md).

Each service has two CPUs and 1,536 MiB RAM; Antalya queries use at most two threads
and 1 GiB, and Elasticsearch has a 768 MiB heap. Relevant query/result, condition,
uncompressed and filesystem caches are disabled by the harness. OS, mark and
text-index caches can remain warm. The 12-logical-CPU Ryzen 5 PRO 4650U host is
shared and unpinned; other projects remained active, although no task-owned
builds or tests overlapped timing. Absolute times and small differences are noisy.
Nearest-rank p95 is the maximum of seven samples, not a production tail estimate.

The main fixture repeats eight base patterns inside one complete bucket; group
suffixes bound each group's occurrence count. The isolated
index profile includes both repeated and unique text, but still is synthetic.
These results establish no universal engine ranking, production ingestion rate,
concurrency limit, late-event behavior or Iceberg latency. They do not recreate
the original large event dataset discussed in `tests.txt`. The existing Iceberg
probes use four unpartitioned files and handwritten predicates; they do not yet
qualify min/max pushdown for the current generated Sigma SQL.

The separate [libwildcard implementation](https://github.com/f1b0-gh/pg_wildcard/tree/main/libwildcard)
provides bounded fragment filters, indexed rule dispatch, selective staging and
Puffin lake pruning. RSigma does not currently depend on it. Its ASCII-derived
views are not interchangeable with Sigma Unicode semantics, and its multi-rule
benchmark uses another engine version, mapping and resource profile. Reusing those
mechanisms requires preserving RSigma's exact predicates and occurrence contracts.
