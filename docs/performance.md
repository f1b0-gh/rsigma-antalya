# Performance comparison

The Elasticsearch comparisons use **hot MergeTree**, Antalya **26.6.8.20004**,
Elasticsearch **9.5.6**, pySigma **1.5.1**, ClickHouse backend **1.1.1** and
Elasticsearch backend **2.1.1**. A separate [Iceberg source-window comparison](#iceberg-source-window-pruning)
measures the runner-generated SQL on pinned snapshots. Neither profile measures
Antalya swarm or end-to-end runner throughput.

The query comparison checks required outputs against fixture oracles before
admitting a route to timing. Each Elasticsearch comparison series has two
warmups and seven rotating samples. SQL/settings, source and
binary hashes, plans, read counters, raw samples, preparation/storage costs and
service cleanup receipts stay in ignored local evidence. Conversion is outside
query clocks; the [standard harness](../tests/performance/README.md) measures it
separately. The [experimental laboratory](../experimental/sql-performance/README.md)
contains the isolated layout, indexing and shared-scan profiles.

## Matched detection and event-count comparison at 4 GiB

Two fresh service sessions give **each engine 4 GiB and two CPUs**;
Elasticsearch uses a 2 GiB heap. Antalya retains two query threads and the 1 GiB
query cap. Both sessions confirm actual allocator decay of 5,000 ms. Detection
SQL/settings/warnings are unchanged from the scalar-qualified baseline.
The event-count query is unchanged by the native distinct specialization.
The distinct comparison uses the separate fresh cohort below.
Admitted pySigma query text is freshly reconverted and verified unchanged.
Eight-event identity controls precede the one-million-event measurements.
Every displayed route passes exact output admission, with two warmups
and seven rotating samples per series. SQL, settings and warnings for these six
RSigma cases remain byte-identical after the native distinct change.

Reference MergeTree ordered by occurrence ID, no text index; client wall median
milliseconds, session A / B, including HTTP and decoding:

| Case | RSigma | Native witness | pySigma CH | ES\|QL | Lucene |
|---|---:|---:|---:|---:|---:|
| contains | 45.83 / 50.61 | — | 80.09 / 84.32 | 70.82 / 62.62 | 29.97 / 25.99 |
| cased | 30.84 / 119.21 | — | — | — | — |
| regex | 41.54 / 267.55 | — | 40.39 / 230.56 | — | — |
| empty_string | 35.27 / 160.57 | — | 34.43 / 175.50 | 55.74 / 289.24 | 11.31 / 62.90 |
| numeric_mixed_list | 31.16 / 174.97 | — | 27.10 / 155.21 | 50.31 / 184.02 | 22.92 / 89.74 |
| count | 121.21 / 384.23 | 89.54 / 254.53 | — | 134.94 / 333.05 | — |

Detection queries return counts; correlations return complete bucket/group/count
triples. Native witnesses are valid for this fixture's unique events and complete
buckets; they are not general correlation rewrites. The comparisons use a shared,
unpinned host and post-ingestion warmups, not a dedicated throughput environment.
Session B has substantial timing variation across both engines; a contemporaneous
host sample records CPU PSI `avg10=44.97%`. This is an observation of contention,
not an attribution of every difference. Count changes ranking against ES|QL
between sessions. Lucene remains faster on several admitted detection counts. These results do not establish a universal
engine ranking or qualify Iceberg.

The paired pre-fix count medians are **122.68 / 369.88 ms**, versus
**121.21 / 384.23 ms** currently.
The clock/count corrections show no consistent speedup for that broad
fixed-bucket count. Their gains concern selective timestamp access and direct
per-trigger sliding counts.

## Native exact distinct

With `distinct_mode=exact`, direct single-field `value_count` retains qualified plain integer/Bool keys
instead of rendering them as strings before hashing. The observed plan changes
from `uniqExact(String)` to `uniqExact(Int64)`; valid-schema guards reduce to
identity casts. `uniqExact` is explicit, so the specialized route remains exact
even if the host changes `count_distinct_implementation` to an estimator.
See [activation and fallback boundaries](optimizations.md#maintained-paths).

A separate one-million-row hot probe uses 4 GiB / two CPUs, two query threads,
a 1 GiB query cap, two warmups and five rotating measured samples. Full
bucket/group/count outputs match independent oracles on every execution.
Values below are **server medians**, not client HTTP timings:

| Value distribution | Canonical string keys, ms | Native exact keys, ms | Query memory, before → current |
|---|---:|---:|---:|
| Existing eight-pattern fixture | 172 | 142 | 3.57 → 3.40 MB |
| 10,000 values, four groups of 2,500 | 339 | 251 | 4.92 → 4.30 MB |
| One million unique values, one group | 585 | 268 | 105.57 → 46.82 MB |

Server latency falls by 17%, 26% and 54% in this cohort; median user CPU falls
from 220/422/669 ms to 180/258/337 ms. All routes still read one million rows:
this removes representation/hash cost, rather than adding pruning. The guarded
SQL is not shorter; the physical aggregate key is cheaper. These synthetic
cardinality profiles do not establish end-to-end runner throughput or Iceberg
performance.

### Fresh Elasticsearch comparison for distinct

Two fresh sessions give each engine 4 GiB and two CPUs; Elasticsearch has a
2 GiB heap and Antalya retains two query threads and a 1 GiB query cap.
Eight-event controls precede the million-event fixture. All ten series / 70
measured samples, plus their two warmups, match complete bucket/group/count
oracles. The pySigma query is freshly reconverted and unchanged. Client wall
medians include HTTP and decoding; session A / B, milliseconds:

| Route | Client median ms, A / B |
|---|---:|
| Canonical exact keys (paired control) | 233.04 / 157.83 |
| RSigma native exact keys | 198.66 / 137.13 |
| Native ClickHouse witness | 131.82 / 105.86 |
| pySigma ES\|QL `COUNT_DISTINCT` | 215.44 / 129.24 |
| Handwritten exact ES\|QL witness | 229.11 / 224.97 |

Native keys reduce client latency by 13–15% against the paired canonical-key
control. RSigma is 8% below pySigma ES|QL in session A and 6% above it in B;
the ranking reverses on the shared host. Latency is 13–39% below the handwritten
exact ES|QL witness in these two sessions.

The exact ES|QL witness groups by bucket, user and value, then counts those
unique groups; it is a handwritten diagnostic, not pySigma output. The unchanged
pySigma [`COUNT_DISTINCT`](https://www.elastic.co/docs/reference/query-languages/esql/functions-operators/aggregation-functions/count_distinct)
uses HyperLogLog++. It matches the oracle for this fixture's small per-group
cardinality. This fixture does not qualify approximation error bounds at larger
cardinalities. The shared unpinned host and the fixture scope prevent a universal
engine ranking. Neither these bucket queries nor the native witness
qualify per-trigger, chained, session, Iceberg or end-to-end runner performance.

## Timestamp pruning and direct sliding counts

The maintained clock expression exposes matching non-null `DateTime64(6, 'UTC')`
columns to primary-key pruning while preserving type/precision refusals. A
conditional saturating cutoff also preserves correct window boundaries with
expression compilation enabled on the pinned Antalya build.

A separate before/after probe uses the same hot service at 4 GiB / two CPUs,
two query threads and a 1 GiB query limit. Each case has two warmups and five
rotating measured samples. Every output, including warmups, matches an independent
oracle. These are **server median milliseconds**, not the client wall timings in
the Elasticsearch table.

| Workload | Before | Current | Rows read, before → current |
|---|---:|---:|---:|
| Timestamp-ordered million rows, 51 qualifying events | 79 | 24 | 1,000,000 → 8,192 |
| Timestamp-ordered million rows, recent 10,000 events | 68 | 21 | 1,000,000 → 16,960 |
| Complete bucket aggregation over the million rows | 116 | 113 | 1,000,000 → 1,000,000 |
| Direct count, 4,096 events, one-second sliding window | 1,820 | 145 | 4,096 → 8,192 |
| Direct count, 4,096 events, 4,096-second sliding window | 2,333 | 162 | 4,096 → 8,192 |

The selective plan reads one of 123 granules in the first case. The broad scan
shows no substantial improvement. Direct counts return 4,095 complete trigger
rows, including timestamp, event ID, value, propagation wave and dispatch order.
Their prefix/ASOF route reads the input twice but avoids accumulating and copying
replay arrays; measured query memory falls from about 159 MB to 8 MB. The observed
12.6× / 14.4× gains apply to this bounded dense-group fixture.

This specialization requires direct sliding `event_count` output without evidence,
event display, retention or active runtime controls. It preserves the 4,096-input
group cap and identity checks. Chained/stateful/evidence profiles retain replay;
the runner's publishable correlations require contribution evidence and do not use
this specialization. The fixed-bucket Elasticsearch comparison does not establish
an Elasticsearch equivalent for these per-trigger outputs. Neither probe qualifies
Iceberg pruning or end-to-end runner throughput.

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
The physical-layout and incremental-state profiles remain experimental: synthetic
filters do not select a production ordering key. Shared scans are now maintained
for compatible detections, with per-rule outputs and provenance; see
[batch sizing](../iceberg-optim.md#runner-batch-sizing).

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
fixture documents 63/76 admitted route/case combinations;
this comparison reruns the routes shown in its table. See the
[functional support matrix](rule-support.md).

The historical staged profiles explicitly labelled **1.5 GiB** give each service
two CPUs and 1,536 MiB RAM; Antalya queries use at most two threads and 1 GiB,
and Elasticsearch has a 768 MiB heap. The main comparison uses the 4 GiB
configuration stated above. Relevant query/result, condition,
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
the original large event dataset discussed in `tests.txt`. The Iceberg comparison
below qualifies native source-window bounds on the actual runner-generated SQL
for its separate unpartitioned fixture.

The separate [libwildcard implementation](https://github.com/f1b0-gh/pg_wildcard/tree/main/libwildcard)
provides bounded fragment filters, indexed rule dispatch, selective staging and
Puffin lake pruning. RSigma does not currently depend on it. Its ASCII-derived
views are not interchangeable with Sigma Unicode semantics, and its multi-rule
benchmark uses another engine version, mapping and resource profile. Reusing those
mechanisms requires preserving RSigma's exact predicates and occurrence contracts.

## Cardinality modes

The maintained pySigma comparison explicitly uses `distinct_mode=exact` for
RSigma. Production conversion defaults to hybrid HyperLogLog for `value_count`.
The [separate cardinality probe](optimizations.md#distinct-cardinality-policy)
reports estimate error and memory as well as latency; its results must not be
substituted into the exact comparison or interpreted as Iceberg performance.

## Iceberg source-window pruning

The runner retains native timestamp comparisons against typed microsecond bounds
for flat and column-mapped sources. This exposes Parquet statistics that the old
`toUnixTimestamp64Micro(toDateTime64(ts,6,'UTC'))` predicate could not use.
Derived ECSpect timestamps and explicit logical rule clocks retain their existing
validation paths. Tenant filtering, pinned snapshots, canonical duplicate
validation and complete correlation lookbacks are unchanged.

The comparison executes SQL exported by the previous and current runner against
the same snapshot: 1,048,576 events, four unpartitioned Parquet files, one local
Antalya **26.6.8.20004** server with **4 GiB / two CPUs**, local RustFS and a REST
catalogue. The runner's **512 MiB**, two-thread and 30-second query limits remain
in force. Two fresh service sessions use two warmups and five rotating samples
per route. Query/result, condition, uncompressed and filesystem caches are
disabled; metadata and OS caches can remain warm. Other host workloads remain
active. The timer includes HTTP and JSON decoding, excluding fixture preparation,
Rust query export, oracle checks and result sorting.

Detection returns original rows. Correlation returns the full event-count output
and every contribution identity, timestamp and detection ID. Every warmup and
sample must match both the previous runner and an independent fixture oracle.
Appending a conflicting row in a later snapshot must not affect the pinned scan;
conflicting hot duplicates must fail in both versions, including a duplicate
whose payload does not match the rule. A pruning-disabled control checks result
equivalence. See the [reproduction command](../experimental/sql-performance/README.md#runner-generated-iceberg-scans).

Client median milliseconds, sessions **A / B**:

| Query | Previous runner | Native bounds |
|---|---:|---:|
| Detection, 512 ms window | 421.55 / 384.36 | 180.62 / 164.82 |
| Detection, 512 ms window, mixed hot/cold | 455.09 / 470.05 | 299.98 / 260.15 |
| Event count, 512 ms checkpoint + 1 s lookback | 423.54 / 429.71 | 211.42 / 209.51 |
| Event count, same window, mixed hot/cold | 482.28 / 547.71 | 278.66 / 307.88 |
| Detection, empty window after the data | 464.65 / 399.51 | 168.29 / 150.98 |
| Event count, after-data window with retained lookback | 418.84 / 452.90 | 228.88 / 236.33 |
| Detection, 65.536 s window | 693.65 / 727.08 | 526.03 / 564.60 |
| Event count, 65.536 s checkpoint + 1 s lookback | 655.38 / 797.82 | 547.65 / 560.65 |

For selective detection, both sessions read **1 / 116** Parquet row groups instead
of **116 / 116**, reducing S3 read-buffer bytes **32.72 → 4.20 MB** and S3 read
requests **14 → 11**. The eight matches retain their original payloads. Mixed
sources overlap on half the Iceberg event IDs and produce the same eight findings.
The empty detection window decodes zero row groups; a correlation after the data
still reads its required lookback. The 65.536 s window covers 6.25% of the dataset,
not a full-source scan. All 160 timed executions pass output admission, all have
query-log counters, and eight deliberate conflict cases refuse as expected.

These results qualify Parquet row-group pruning, not partition evolution,
position/equality deletes, remote object-store latency or swarm execution. File
metadata still returns four candidates; no file-level pruning gain is claimed.
The separate [access-path audit](../iceberg-optim.md#access-path-audit-metrics-layout-and-transport)
reproduces this limitation, identifies missing explicit zero null counts, and
tests writer metrics, layout, reader settings, payload retrieval and shared scans.
`read_rows` can count rows after Parquet filtering: use `ParquetReadRowGroups`,
`ParquetPrunedRowGroups` and object-store counters to assess physical work.
A 65,536-event full-span control retains all eight row groups; its latency varies
and does not establish a broad-scan speedup. A separate PyArrow 20.0.0 fixture
writes four row groups without timestamp statistics and verifies their input
footers. With reader pruning enabled, both generated routes must retain all
matching payloads and return an empty result for the outside window. This is a
finite fallback check, not qualification of every writer or statistics encoding.

Two additional coverage cases remain: fractional stored timestamps in the engine
boundary inventory, and a cold-only match in the mixed performance control.
The boundary inventory currently uses integral-second rows with fractional bounds;
all mixed benchmark matches occur in the hot overlap. Cold-only queries are
measured separately.

This is a separate Iceberg before/after comparison, not a new Elasticsearch
ranking: the hot comparison above has different output and storage contracts.

## Combined Iceberg catalog and concurrency

The [combined million-event benchmark](../iceberg-optim.md#combined-million-event-catalog)
measures 64 mixed detection rules with complete original payloads, fresh source
checks and 1/2/4 concurrent requests. Two fresh sessions over byte-identical
Parquet files admit all **168 catalog executions**: 120 measured and 48 warmups.

For an 8,192-event source window producing 62,651 rule/event matches, median
whole-catalog time falls from **36.07 / 25.94 s** for interleaved individual queries
to **3.31 / 1.55 s** for clustered files, read pins and four concurrent batches of
16. Both starting and optimized routes already have native time bounds and valid
file statistics. The detailed comparison separates layout, batching, read pins
and concurrency; their gains must not be added to earlier isolated measurements.

This is an experimental SQL HTTP/JSON workload on local S3, not a production
throughput or tail-latency qualification. It excludes Rust Arrow admission and
completion, correlations, triage, alert-envelope serialization and SIEM delivery.
The producer is flat PyArrow 20; the nested Rust producer remains separately
qualified. The existing hot Elasticsearch comparison is unchanged.
