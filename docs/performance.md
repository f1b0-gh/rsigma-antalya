# Performance comparison

## Automatic correlation scans with complete evidence

The catalogue planner automatically shares compatible count, exact-distinct and
approx correlations. The release runner is qualified on one million canonical
events, three rules and all **2,931 occurrences with complete evidence**, using
Antalya 26.6.8.20004, four Iceberg files, local S3 and a hot MergeTree control.
Two fresh 4 GiB/two-CPU sessions reverse baseline/current order; every execution
passes the independent input oracle and byte-identical semantic digest comparison.
The baseline already shares scans. These measurements isolate the new bounded
exact canonical state and evidence-write coalescing, at the same 256 MiB spill
threshold and unchanged 512 MiB/two-thread/30-second query limits.

Median seconds, sessions B / C:

| Route | Data SELECT, before → current | Complete runner, before → current |
|---|---:|---:|
| Iceberg catalogue | 5.67 / 6.56 → **3.02 / 3.39** | 13.42 / 14.70 → **11.06 / 11.68** |
| Hot MergeTree | 5.62 / 5.44 → **3.15 / 3.07** | 13.12 / 13.78 → **11.30 / 13.34** |

Iceberg data-query CPU falls **47–49%**, from 8.13 / 9.12 to 4.32 / 4.67 s.
Both versions still read one million rows, four row groups and 2.53 MB from S3.
Compressed aggregation spill falls from about 34.2 to 20.3 MB; uncompressed spill
grows from 72.1 to 87.6 MB. Peak tracked query memory is about 318 MB on Iceberg,
but the hot path's peak increases from about 279–282 to 313 MB. This is a CPU
optimization with bounded exact states, not a universal memory reduction.

Each route has two warmups and three measured runs per session. The host is shared
and unpinned; phase timings, especially hot encoding and tail samples, vary with
contention. The complete clock includes planning, admission, Arrow, terminal
proof, decoding, encoding and cleanup. Independent input-oracle checks and final
cross-run equality, setup, durable publication and downstream delivery are outside
it. Phase medians cannot be added to reconstruct a median total. The fixture has
at most two selected distinct values per group, so it does not qualify approximate
accuracy at high cardinality or establish a new Elasticsearch ranking.

See [reproduction](../experimental/sql-performance/README.md#runner-correlations-with-complete-evidence),
[canonical/spill boundaries](../iceberg-optim.md#full-runner-costs-and-bounded-aggregation)
and [catalogue eligibility](runner-consumer.md#automatically-plan-correlation-scans).

### Storing the event ID once

On flat scalar sources the runner keeps the event ID in the grouping key and
checks the remaining fields for conflicting copies. Two fresh release-runner
sessions compared this change with storing the ID in both the key and the
aggregate. Each used one client, one-second query-log publication and the same
one-million-event fixture. Session B reversed the order. All 32 requests
returned 2,931 findings and 93,750 contributions, with byte-identical evidence
for both versions on each source.

| Source | Confirmed seconds, baseline → candidate (A) | Confirmed seconds, baseline → candidate (B) | Compressed spill, baseline → candidate |
|---|---:|---:|---:|
| Hot MergeTree | 3.400 → 3.265 | 3.319 → 3.278 | 19.1 → 14.4 MiB |
| Direct Iceberg | 3.409 → 3.464 | 3.291 → 3.289 | 19.3 → 14.7 MiB |

Each latency is the median of three measured requests after one warmup.
Compressed spill fell on both tiers in both sessions. Direct Iceberg's median
data SELECT was faster in both sessions, while its confirmed completion time
moved by +1.6% and −0.1%. The full clock includes the wait for the terminal
query-log record.

### Identity-sorted hot tables

The runner uses ordinary aggregation by default. A dedicated sealed-hot runner
reading MergeTree tables sorted by event ID can reduce memory during identity
deduplication with the following ClickHouse profile settings.

```sql
SETTINGS optimize_aggregation_in_order = 1,
         aggregation_in_order_max_block_bytes = 1048576,
         read_in_order_two_level_merge_threshold = 2
```

Use the three settings together in a deployment-specific ClickHouse profile.
On the million-event, three-rule scan with 1, 4, 16 and 64 parts, median peak
query memory fell from 297–307 MiB to 63–189 MiB. The profile eliminated
13–15 MiB of compressed spill per query. On the single-part table, median
confirmed runner time fell from 3.44 to 2.03 seconds and from 4.14 to 2.61
seconds in two sessions with reversed treatment order.

Enabling only `optimize_aggregation_in_order` exceeded the 512 MiB limit on
four parts. At 256 parts the faster setting varied between sessions. At 1,024
parts the bounded profile consumed 30% more query CPU time while still avoiding
spill. Check `EXPLAIN PIPELINE` for
`AggregatingInOrderTransform`, then compare complete runner latency on the
deployment's active-part distribution. A different sorting key can leave the
hash aggregation plan in place. The runner creates its own hot window copies
with `ORDER BY tuple()`.

### Time to confirmed completion

The runner waits for a matching terminal query-log record before accepting the
Arrow result. To test the cost of that wait, two fresh Antalya 26.6.8.20004
sessions ran the three-rule, million-event scan on the runner with the Iceberg
equality-delete fix. The two profiles used different values of
the server setting `query_log.flush_interval_milliseconds`. The sessions
reversed the setting order. All 72 requests (48 measured and 24 warmups)
returned 2,931 occurrences and 93,750 evidence contributions per request.

| Source | Simultaneous requests | Median confirmed time at 7,500 ms | At 1,000 ms |
|---|---:|---:|---:|
| Hot MergeTree | 1 | 8.43 s | 4.49 s |
| Direct Iceberg | 1 | 12.05 s | 4.95 s |
| Hot MergeTree | 2 | 10.88 s | 7.01 s |
| Direct Iceberg | 2 | 12.83 s | 6.82 s |

With one client, the median wait for proof fell from 3.88 to 0.85 seconds on
hot and from 7.65 to 0.61 seconds on direct Iceberg. At two clients, query time
and alignment with the flush interval also affected the result. For a deployment
trial, use this ClickHouse server configuration fragment and measure completed
requests, new query-log parts and merge output.

```xml
<clickhouse>
    <query_log>
        <flush_interval_milliseconds>1000</flush_interval_milliseconds>
    </query_log>
</clickhouse>
```

The benchmark restarted the owned server and verified the effective interval
before timing each profile. The shorter interval cut terminal polls from 32.4 to 8.7 per
request, while combined new-part and merge output rose 16%. Both profiles used
two CPUs and 4 GiB per server, on a shared host. [Completion protocol](../antalya-question.md#8-response-completion-versus-query-log-publication)

## Matched hot, Iceberg and Elasticsearch

The 2026-11-28 README comparison used Antalya **26.6.8.20004**, Elasticsearch **9.5.6**, pySigma **1.5.1**, ClickHouse
backend **1.1.1**, Elasticsearch backend **2.1.1**, and PyArrow **20.0.0**.
The [reproduction procedure](../experimental/sql-performance/README.md#matched-hot-iceberg-and-elasticsearch-comparison)
uses a current release build of the converter and pinned service images.

The [README comparison table](../README.md#performance-comparison) shows the range
of session medians for each route. To compare routes within the same session, use
the pairs below, in milliseconds for session A / session B. RSigma generated
a scalar `countIf` query for substring detection on all three storage paths.
The control used a separate generated query for the matching event IDs.

| Workload | RSigma hot (ClickHouse) | RSigma cold (Iceberg) | pySigma hot | pySigma ES\|QL | pySigma Lucene |
|---|---:|---:|---:|---:|---:|
| Substring detection (count) | 38.20 / 40.02 | 65.26 / 60.33 | 66.24 / 60.16 | 61.36 / 52.78 | 18.89 / 18.87 |
| Event count | 123.12 / 126.76 | 110.46 / 131.94 | unsupported | 182.34 / 213.33 | unsupported |
| Distinct, exact | 104.19 / 117.02 | 125.27 / 124.05 | unsupported | unsupported | unsupported |
| Distinct, approx | 114.13 / 111.66 | 124.33 / 124.42 | unsupported | 186.05 / 187.82 | unsupported |

The cold Iceberg column uses direct snapshot reads. The same benchmark also measured the cost of
[resolving the snapshot through the REST catalogue](#iceberg-catalogue-overhead) on each query.

All **238 measured executions and 68 warmups** match the independent oracle.
Eight-event controls first verify complete source rows, detection identities and
correlation tuples. The million-event detection returns 500,000 matches; each
correlation returns 978 complete bucket/group/count tuples. Exact distinct uses
`distinct_mode=exact`; the **approx** row includes RSigma on hot and Iceberg
sources, and pySigma ES|QL. RSigma currently uses hybrid HyperLogLog and ES|QL
uses HyperLogLog++. At most two distinct selected values per group make this a small-set
correctness check, not an estimator accuracy qualification. Approx has no consistent
speed advantage over exact on this fixture; see the separate
[high-cardinality diagnostic](optimizations.md#distinct-cardinality-policy).

The absent exact ES|QL result is intentional: pySigma emits approximate
`COUNT_DISTINCT`. Lucene does not supply the required complete correlation output.
pySigma CH admits substring detection but its correlation SQL omits
`correlation_bucket` and is refused by Antalya (`UNKNOWN_IDENTIFIER`). These
refusals are retained separately from successful timings; no failed route receives
a speed estimate. No handwritten query replaces a generated reference query.

### Dataset, physical access and timing contract

Every route uses the same one-million-event, eight-pattern fixture. Per-file
logical hashes check Parquet input against the canonical event generator;
Elasticsearch receives those events in ID order with fixed 2,000-event batches,
independent of the Parquet layout. The selected `time256k` profile has four flat,
non-partitioned files ordered by timestamp then ID, two timestamps per file,
ZSTD/dictionary encoding and one 250,000-row group per file (262,144-row target).
File inventory, timestamp bounds and zero timestamp nulls are verified. Hot MergeTree is copied
from this Iceberg snapshot with identical column types, ordered by ID, without a
text index, and consolidated into one part. Elasticsearch uses indexed keyword
fields, a lowercase keyword multifield for caseless matching, one shard, no
replicas and one merged segment. These are different physical access paths.

Each query engine receives **4 GiB and two CPUs**. Elasticsearch uses a **2 GiB
heap**; Antalya queries use **two threads, a 1 GiB memory cap and a 60 s timeout**.
Iceberg also uses local S3 (**512 MiB/one CPU**) and a REST catalogue
(**384 MiB/one CPU**); those resources are additional to Antalya's budget.
Two fresh sessions run sequentially on the same shared, unpinned host. Each
workload has two warmups and seven rotating samples per admitted route.
Query/request/condition and filesystem caches are disabled; warm metadata and OS
caches are allowed. This is not a cold-cache or remote-cloud benchmark.

The query clock includes engine metadata work and HTTP/JSON decoding. It excludes
conversion, ingestion, consolidation, host source/schema checks, the runner's
read-pin authority protocol, Arrow admission/completion, triage and SIEM delivery.
It measures detection counts and fixed-bucket correlations, not full detection
payloads, correlation evidence, per-trigger/session/chained rules or an Antalya
swarm. Source checks and explicit binding are performed during preparation; the
separate [read-pin contract](iceberg-read-pin.md) remains required for execution
through the runner.

### Iceberg catalogue overhead

Both routes read the same snapshot. Routine rule runs and replay use the direct
binding to its metadata JSON. The REST catalogue column measures a query by
logical table name through `DataLakeCatalog`, including Antalya's per-query
lookup. Values are median milliseconds for sessions A / B. The added latency
uses the unrounded medians.
[Read path use cases and runner checks](iceberg-read-pin.md#choosing-a-read-path)

| Workload | Direct snapshot read | REST catalogue | Added latency |
|---|---:|---:|---:|
| Substring detection (count) | 65.26 / 60.33 | 92.60 / 99.62 | +27.34 / +39.28 |
| Event count | 110.46 / 131.94 | 167.70 / 183.91 | +57.24 / +51.96 |
| Distinct, exact | 125.27 / 124.05 | 149.76 / 157.64 | +24.48 / +33.59 |
| Distinct, approx | 124.33 / 124.42 | 147.35 / 143.73 | +23.02 / +19.31 |

Every Iceberg query read all four files and all four Parquet row groups. Direct reads
issued four S3 GETs and four HEADs. The catalogue route added one REST lookup,
one S3 GET and one S3 HEAD per query in both sessions. The latency difference
includes all of that work. The scalar detection reported 1,000,000 rows read on
hot and on both Iceberg paths, and 500,000 matches.

### Preparation, storage and interpretation

Complete million-event fixture preparation takes **155.2 / 164.6 s**, including data
generation, upload, Elasticsearch bulk indexing, Iceberg import, hot materialization
and both consolidations. This is a combined preparation cost, not an ingestion
throughput comparison between engines. Recorded storage counters, decimal MB:

| Stored representation | Session A / B, MB |
|---|---:|
| Parquet data files, excluding Iceberg metadata | 1.86 / 1.86 |
| MergeTree compressed data, excluding other server storage | 10.99 / 10.99 |
| Elasticsearch primary index store | 35.37 / 35.40 |

The eight repeated patterns compress well. Both sessions recorded lower latency
on direct Iceberg than on ES|QL for event count and approximate distinct.
ES|QL and Lucene each returned the substring count faster than direct Iceberg.
The indexed and selective-access experiments keep their filters in `WHERE`
so the engine can use them for pruning.

The separate [paired layout qualification](../iceberg-optim.md#qualified-broad-scan-layout)
measures **38–52% lower latency** against the original sixteen-file/128-group
baseline. This is a physical-layout improvement on a highly compressible fixture,
with higher per-query peak memory, not a new SQL algorithm or universal file-size
recommendation. Reader defaults are retained; filesystem-cache experiments stay
outside the README table. Host pressure and raw samples are retained; two sessions
do not establish a universal engine ranking or production tail latency.

SQL/settings, fixture and dependency hashes, converter build provenance,
manifest metrics, physical counters, raw samples, storage/preparation costs and
successful owned-service cleanup receipts remain in ignored local evidence.
The [standard harness](../tests/performance/README.md) separately measures
conversion and a broader modifier matrix. The diagnostics below qualify specific
optimizations on their stated fixtures; their clocks and workloads must not be
mixed with the README comparison table.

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

For a hot `CommandLine|contains: whoami` detection over 524,288 replayed
Scenar rows, the trigram index read 1 of 64 granules with a single injected
positive and returned the correct ID. Median client time fell from 18.82 to
10.34 ms and from 49.94 to 20.86 ms in the two sessions. A hit every 69 rows
kept all 64 granules. The index added 19.35 MB to the 2.84 MB field projection
and took an estimated 70 or 27 sparse queries per load to repay its extra
insert time. Measure this trade-off for each field and hit distribution.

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

Non-equivalent reference routes never enter timing tables. In the broader modifier matrix,
pySigma CH admits an extra case-sensitive value and lacks the correlation bucket;
Elasticsearch routes refuse `cased` and fail the regex oracle; Lucene cannot emit
these bucketed correlations. ES\|QL passes the complete fixed buckets here, which
does not establish arbitrary sliding-window equivalence. The broader standard
fixture documents 63/76 admitted route/case combinations;
the matched storage comparison reruns the routes shown in its table. See the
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
concurrency limit or late-event behavior. Only the explicitly labelled Iceberg
profiles qualify Iceberg latency. They do not recreate the original large event
dataset discussed in `tests.txt`. The Iceberg comparison below qualifies native
source-window bounds on the actual runner-generated SQL for its separate
unpartitioned fixture.

The separate [libwildcard implementation](https://github.com/f1b0-gh/pg_wildcard/tree/main/libwildcard)
provides bounded fragment filters, indexed rule dispatch, selective staging and
Puffin lake pruning. RSigma does not currently depend on it. Its ASCII-derived
views are not interchangeable with Sigma Unicode semantics, and its multi-rule
benchmark uses another engine version, mapping and resource profile. Reusing those
mechanisms requires preserving RSigma's exact predicates and occurrence contracts.

## Cardinality modes

The matched storage comparison separates **exact** and **approx** distinct rows.
Approx is the default for `value_count`; its current configuration token is
`distinct_mode=hll`. Use `distinct_mode=exact` for exact cardinality.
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
ranking: the README comparison has a different output contract.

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
qualified. Its timings cannot replace the README comparison.
