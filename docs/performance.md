# Performance comparison

## Hosted README benchmarks

The first five README rows compare workloads on two independent GitHub-hosted machines at [RSigma Antalya `b4306ad2`](https://github.com/f1b0-gh/rsigma-antalya/tree/b4306ad219576eca57cc792d6ca7d4653232a1f2). Each query engine had two CPUs and 4 GiB. Each host rotated the query order, ran two warmups and recorded twelve trials per route. The displayed range spans the two client medians in milliseconds, including HTTP and result decoding. The timer excludes preparation, index builds and the runner. The [local runner measurements](#time-to-confirmed-completion) include terminal confirmation and evidence. [Campaign and raw samples](https://github.com/f1b0-gh/socathlon/actions/runs/46290512796) · [Reproduce the matrix](https://github.com/f1b0-gh/socathlon/blob/81b1902e9b16d816bca567669b49eb260e6827f4/docs/search-comparison.md#complete-engine-comparison)

- **Counts.** Hot and direct Iceberg each held the full million-event input. The mixed route read disjoint halves and aggregated across both tiers. The substring matched four of eight repeated values, covering 500,000 events. The hot scan read a million input rows. The count projection needed only eight frequency rows. Grouped event count returned 978 bucket/group/count tuples. For distinct counting, 500,000 selected integer values fell in one group. The scan and hot projection timings appear below.
- **URL substring.** Each timed route returned the same 144 ordered occurrence/event-ID pairs from one million events. Mixed storage contributed 48 from hot and 96 from Iceberg. The indexed Iceberg route read three of eight files, retaining the file with Unicode matches and the file omitted from the index. Elasticsearch used a lowercase keyword. The timed pySigma ClickHouse query used a stored `lowerUTF8(url)` column (5,229,543 compressed bytes on each host). On the raw column its generated `ILIKE '%attack%'` found 96 occurrences and missed all 48 containing `ATTACK`.
- **Regex.** The 49-hour fixture contains 13,009 source occurrences. Ten match, and nine events remain after deduplicating a hot/archive overlap. The generated routes all used `.*[0-9]+/v[12]/[0-9]+.*`. It matched the native RE2 oracle on this corpus. The original Sigma expression `\d+/v[12]/\d+` also passed on ClickHouse but returned zero hits through both pySigma Elasticsearch backends. The campaign artifacts include native mixed-tier timings with and without the hot prefilter.

The unsupported cells refer to the pinned pySigma backends and the requested output. The ClickHouse backend omits the time bucket from its grouped count and distinct results. The Lucene backend refuses correlation rules. ES|QL exposes approximate `COUNT_DISTINCT` for the distinct workload. [Backend admission rules](qualification/performance.md#workload-and-admission)

| Access path | Exact (A / B, ms) | Approx (A / B, ms) | Approx count |
|---|---:|---:|---:|
| Hot scan | 33.57 / 33.94 | 32.97 / 32.81 | 500,412 |
| Hot projection | 22.04 / 21.54 | 11.24 / 12.60 | 500,412 |
| Direct Iceberg | 38.43 / 38.92 | 38.13 / 39.08 | 500,412 |
| Hot + Iceberg | 42.92 / 43.61 | 41.98 / 44.44 | 500,412 |
| Elasticsearch ES\|QL | unsupported | 29.33 / 31.95 | 503,015 |

The handwritten single-tier regex controls took 6.44 / 6.85 ms on hot ClickHouse and 17.80 / 18.14 ms on direct Iceberg (session A / B).

### Earlier hosted comparisons

The earlier distinct campaign also measured the Iceberg REST catalogue. The smaller fixture with one or two values per group serves as a correctness control. [Event-count results and controls](https://github.com/f1b0-gh/rsigma-antalya/pull/66)

For the distinct timings, the same Sigma rule selects 500,000 unique integer event IDs in one group and one time bucket across hot ClickHouse, direct Iceberg and Elasticsearch. Both sessions rotated the routes, ran two warmups and recorded seven timings per route. Each execution had to return the expected bucket and group. The exact count was 500,000. The approximate counts were 500,412 on Antalya (+0.0824%) and 503,015 on ES|QL (+0.603%). The hot scan read one million rows and the hot projection read eight. [Matched run and samples](https://github.com/f1b0-gh/rsigma-antalya/actions/runs/46280829023)

| Access path | Exact (A / B, ms) | Approx (A / B, ms) | Approx count |
| --- | ---: | ---: | ---: |
| Hot scan | 53.81 / 44.83 | 47.58 / 46.90 | 500,412 |
| Hot projection | 28.83 / 29.72 | 14.76 / 14.68 | 500,412 |
| Direct Iceberg | 55.64 / 53.98 | 51.88 / 54.26 | 500,412 |
| Iceberg catalogue | 69.27 / 63.88 | 62.60 / 63.81 | 500,412 |
| Elasticsearch ES\|QL | unsupported | 48.29 / 45.68 | 503,015 |

### Hosted substring and regex comparison

Two fresh SOCathlon hosts ran Antalya 26.6.8.20004 and Elasticsearch 9.5.6 with two CPUs and 4 GiB per engine. Each route ran two warmups and twelve measured queries in rotating order. The table gives median client milliseconds in session A / B, including HTTP, decoding and result shaping. Data preparation and index builds are outside the timer. [CI run and raw samples](https://github.com/f1b0-gh/socathlon/actions/runs/46283182256)

| Workload | Antalya baseline | Antalya with optimization | Lucene |
|---|---:|---:|---:|
| Scalar substring count on hot data | 8.16 / 7.81 | 4.59 / 3.97 | 6.27 / 5.62 |
| Ordered URL occurrences on direct Iceberg | 53.29 / 52.68 | 34.72 / 29.90 | 56.87 / 56.88 |
| Scoped regex over hot and direct Iceberg | 17.38 / 17.59 | 19.20 / 18.82 | 10.42 / 9.82 |

**Broad count.** Four of eight raw values of `E` matched the Sigma predicate, for 500,000 events out of one million. The hot count projection read eight frequency rows in one mark. The ordinary scan read one million rows in 123 marks. The projection was faster than the scan in 11 of 12 pairs on each host. It added 443 bytes per host and took 33.94 / 34.60 ms to create and materialize on the existing part. Its advantage depends on repeated values and a count-only result. The remaining routes were direct Iceberg 15.20 / 13.54 ms, pySigma ClickHouse 25.30 / 20.45 ms and pySigma ES|QL 15.83 / 14.70 ms. [Count pipeline and required grouping](clickhouse.md#default)

**Selective URL.** The Iceberg scan, the libwildcard file guard and the generated pySigma Lucene query returned the same 144 ordered occurrence/event-ID pairs from one million events. Each of three files contributed 48 matches: one indexed ASCII file, one containing `ATTACK` that failed the ASCII coverage check, and one deliberately omitted from the index build. The guard cut reads from eight files and 128 row groups to three files and 48 groups. Including the planner call, it beat the scan in all 24 pairs. The producer checked seven files and indexed six. The build took 0.665 s on each host and used 702 bytes plus a 482 / 492-byte coverage record. Elasticsearch used a lowercase-normalized `keyword` URL, with the same Paris site and half-open time scope. That mapping and the distribution of matches across files matter to this comparison.

**Scoped regex.** This engine control uses handwritten ClickHouse SQL and a native Elasticsearch regexp. A 49-hour window contained nine matching logical events across overlapping hot and archived data. The exact RE2 query, the candidate trigram prefilter followed by RE2, and a native Lucene regexp agreed on all ten source occurrences before deduplication. The additional hot prefilter for `/v1` or `/v2` reduced hot marks from 17 to four. Both SQL routes still read three archive files and 184 row groups. The prefilter was faster in only 1/12 and 3/12 pairs, with paired median penalties of 1.90 and 1.23 ms. Keep the ordinary exact query for this workload. Lucene searched one resident keyword index containing both tiers and deduplicated the response on the client. [Queries and fixture](https://github.com/f1b0-gh/socathlon/blob/889d4a88555d3327c3a49406eaaf7b794d2ca5b9/experiments/search_regex.py)

## Matched hot, Iceberg and Elasticsearch

The local campaign on 2026-11-28 compared generated queries on one million events.
Direct Iceberg and hot MergeTree both beat ES|QL for the two supported fixed-bucket
aggregations in both sessions. Lucene returned the broad substring count fastest
among the access paths in this local run.
Each cell gives **median client milliseconds in session A / session B**. These are
local measurements on a shared Ryzen 5 PRO 4650U. [Reproduce the local comparison](qualification/sql-performance.md#matched-hot-iceberg-and-elasticsearch-comparison)

| Workload | RSigma hot (ClickHouse) | RSigma cold (Iceberg) | pySigma hot | pySigma ES\|QL | pySigma Lucene |
|---|---:|---:|---:|---:|---:|
| Substring detection (count) | 38.20 / 40.02 | 65.26 / 60.33 | 66.24 / 60.16 | 61.36 / 52.78 | 18.89 / 18.87 |
| Event count | 123.12 / 126.76 | 110.46 / 131.94 | unsupported | 182.34 / 213.33 | unsupported |
| Distinct, exact | 104.19 / 117.02 | 125.27 / 124.05 | unsupported | unsupported | unsupported |
| Distinct, approx | 114.13 / 111.66 | 124.33 / 124.42 | unsupported | 186.05 / 187.82 | unsupported |

Every one of the 238 measured queries and 68 warmups matched the fixture oracle,
including the separate REST catalogue route below. Eight-event controls checked
complete source rows, detection IDs and bucket tuples. At scale, substring detection
returned 500,000 matches as a count. Each correlation returned 978 bucket/group/count
tuples. Groups contained at most two selected distinct values.
[High-cardinality measurements](optimizations.md#distinct-cardinality-policy)

ES|QL emits approximate `COUNT_DISTINCT`. Lucene cannot return the required
correlation tuples. The generated pySigma ClickHouse correlation lacks
`correlation_bucket` and Antalya refuses it with `UNKNOWN_IDENTIFIER`. These
cells have no execution time. [Backend admission rules](qualification/performance.md#workload-and-admission)

### Dataset, physical access and timing contract

The campaign used Antalya **26.6.8.20004**, Elasticsearch **9.5.6**, pySigma
**1.5.1**, its ClickHouse **1.1.1** and Elasticsearch **2.1.1** backends, and
PyArrow **20.0.0**. The same eight event patterns repeat with unique occurrence
IDs inside a complete bucket. Each engine received two CPUs and 4 GiB.
Elasticsearch had a 2 GiB heap. Antalya used two threads, a 1 GiB query cap
and a 60-second timeout. Local S3 (one CPU, 512 MiB) and the REST catalogue
(one CPU, 384 MiB) used additional resources.

| Route | Physical access |
|---|---|
| Direct Iceberg | Pinned metadata JSON and snapshot, four unpartitioned timestamp/ID-ordered Parquet files, ZSTD and dictionary encoding, one 250,000-row group per file (`time256k`). |
| Hot MergeTree | Same columns and rows copied from Iceberg into one ID-ordered part, without a text index. |
| Elasticsearch | Canonical ID order, 2,000-event bulk requests, indexed keyword fields with lowercase multifield, one shard, zero replicas, one merged segment. |

Each fresh session ran two warmups and seven rotating samples per admitted route.
The timer covered the query, metadata lookup, HTTP transfer and JSON decoding.
Conversion, preparation, host authorization, runner completion, finding/evidence
encoding and delivery were outside it. Query/result, condition and filesystem
caches were disabled. Metadata and OS caches could be warm. RSigma used a scalar
`countIf` for detection and a separate generated query for the identity control.

### Iceberg catalogue overhead

The REST route resolves the same snapshot by logical table name for each query.
Both routes read four files and four row groups. Direct reads used four GETs and
four HEADs. The catalogue added a REST lookup, an S3 GET and an S3 HEAD per query.
Timings are median client milliseconds in A / B. Production read pins also require
fresh host-side authority checks. [Read path contract](iceberg-read-pin.md#choosing-a-read-path)

| Workload | Direct snapshot read | REST catalogue | Added latency |
|---|---:|---:|---:|
| Substring detection (count) | 65.26 / 60.33 | 92.60 / 99.62 | +27.34 / +39.28 |
| Event count | 110.46 / 131.94 | 167.70 / 183.91 | +57.24 / +51.96 |
| Distinct, exact | 125.27 / 124.05 | 149.76 / 157.64 | +24.48 / +33.59 |
| Distinct, approx | 124.33 / 124.42 | 147.35 / 143.73 | +23.02 / +19.31 |

### Preparation, storage and interpretation

Generating, uploading, indexing/importing and consolidating all representations
took 155.2 / 164.6 seconds in total. The eight repeated patterns compress unusually
well. The storage counters below use decimal MB. [Separate layout comparison](iceberg-optim.md#qualified-broad-scan-layout)

| Stored representation | Session A / B, MB |
|---|---:|
| Parquet data files, excluding Iceberg metadata | 1.86 / 1.86 |
| MergeTree compressed data, excluding other server storage | 10.99 / 10.99 |
| Elasticsearch primary index store | 35.37 / 35.40 |

## Automatic correlation scans with complete evidence

The release runner can share a scan for compatible fixed-window event count,
exact distinct and approximate distinct rules. On the separate million-event
runner fixture, one event in 32 matched, all at one timestamp. The three rules
returned **2,931 findings and 93,750 contributions**. This clock starts with
compiled deployments and includes planning, admission, Arrow transfer, terminal
query confirmation, finding decoding and evidence encoding. The independent
oracle and downstream publication are outside it. [Catalogue eligibility](runner-consumer.md#automatically-plan-correlation-scans) · [Run the fixture](qualification/sql-performance.md#runner-correlations-with-complete-evidence)

### Reusing event-ID validation on a protected snapshot

With an eligible direct Iceberg source the host can prove once that the snapshot
has only unique, nonempty IDs. Four measured pairs balanced the execution order
after one warmup per plan on a shared two-CPU, 4 GiB server. The proof plan won
all four pairs and preserved every finding and its evidence. Both plans still
read all four Parquet row groups and 2.53 MB from S3. [Qualification results](https://github.com/f1b0-gh/rsigma-antalya/pull/60)

| Median per three-rule run | Ordinary plan | Reused proof |
|---|---:|---:|
| Confirmed runner, through evidence attachment | 4.733 s | 1.110 s |
| Data query duration | 3.800 s | 0.508 s |
| Server CPU | 4.164 s | 0.419 s |
| Peak query memory | 315 MiB | 31 MiB |

Issuance cost another 0.880 s on an already protected snapshot. Inventory and
protection took 4.08 s across the main table and three control tables combined.
The process-local proof supports up to one million rows on a single protected,
data-only direct source with a native String ID. Every run still checks the
catalogue head and obtains fresh authorization. [Requirements and live test](iceberg-read-pin.md#reusing-event-id-validation)

### Storing the event ID once

Without a proof, the runner groups by ID and checks for conflicting copies
before filtering. On flat discrete scalars, keeping the ID in the key alone
reduced compressed spill from 19.1 to 14.4 MiB on hot and from 19.3 to 14.7 MiB
on direct Iceberg. Confirmed time on Iceberg changed by +1.6% / −0.1% across
two sessions. [Canonical checks and spill limits](iceberg-optim.md#full-runner-costs-and-bounded-aggregation)

An earlier release-runner comparison isolated bounded exact aggregation and
buffered evidence writes on an already shared scan. Median seconds in sessions
B / C follow. Both sessions used a 512 MiB query cap, two threads and a 256 MiB
spill threshold, with two warmups and three measured runs per route.

| Route | Data SELECT, before → current | Complete runner, before → current |
|---|---:|---:|
| Iceberg catalogue | 5.67 / 6.56 → **3.02 / 3.39** | 13.42 / 14.70 → **11.06 / 11.68** |
| Hot MergeTree | 5.62 / 5.44 → **3.15 / 3.07** | 13.12 / 13.78 → **11.30 / 13.34** |

### Identity-sorted hot tables

On sealed hot tables ordered by event ID, the following settings reduced median
peak memory from 297–307 MiB to 63–189 MiB across 1–64 parts and eliminated
13–15 MiB of compressed spill. On a single part, confirmed runner time fell
from 3.44 to 2.03 s and from 4.14 to 2.61 s in paired sessions.

```sql
SETTINGS optimize_aggregation_in_order = 1,
         aggregation_in_order_max_block_bytes = 1048576,
         read_in_order_two_level_merge_threshold = 2
```

Using only `optimize_aggregation_in_order` exceeded the 512 MiB cap on four parts.
At 1,024 parts the full profile used 30% more CPU. Check the actual part counts
and `AggregatingInOrderTransform` in `EXPLAIN PIPELINE`. The runner's own hot
window copies use `ORDER BY tuple()`.

### Time to confirmed completion

The runner requires a matching terminal query-log record. Across 72 requests
(48 measured, 24 warmups), two sessions varied the server publication interval
and reversed treatment order. Every request returned all 2,931 findings and
93,750 contributions. Both server profiles used two CPUs and 4 GiB.

| Source | Simultaneous requests | Median confirmed time at 7,500 ms | At 1,000 ms |
|---|---:|---:|---:|
| Hot MergeTree | 1 | 8.43 s | 4.49 s |
| Direct Iceberg | 1 | 12.05 s | 4.95 s |
| Hot MergeTree | 2 | 10.88 s | 7.01 s |
| Direct Iceberg | 2 | 12.83 s | 6.82 s |

With one client, the median wait for terminal proof fell from 3.88 to 0.85 s
on hot and 7.65 to 0.61 s on direct Iceberg. Combined new-part and merge output
rose 16% across the tested workloads. The server configuration below selects the
shorter interval. [Completion protocol](antalya-reader.md#response-completion-versus-query-log-publication)

```xml
<clickhouse>
    <query_log>
        <flush_interval_milliseconds>1000</flush_interval_milliseconds>
    </query_log>
</clickhouse>
```

## Inverted text indexes

A separate hot study used two CPUs and **1.5 GiB** per engine. ClickHouse used
a trigram text index on the same normalized column used by generated escaped
`LIKE`. Elasticsearch used an indexed keyword and lowercase multifield.
Each route returned a count. ClickHouse also checked all matching IDs outside
timing. The rare predicate matched one of a million events and the common one
about 40%. The table gives median client milliseconds in A / B.

| Data and predicate | RSigma index off | RSigma index on | ES\|QL | Lucene |
|---|---:|---:|---:|---:|
| Repeated text, rare substring | 237.70 / 243.60 | 27.07 / 26.16 | 37.26 / 29.69 | 11.85 / 9.40 |
| Repeated text, common substring | 295.13 / 257.02 | 278.05 / 265.29 | 48.34 / 44.88 | 22.80 / 17.72 |
| Unique text, rare substring | 363.34 / 319.29 | 35.10 / 28.87 | 77.95 / 60.67 | 53.47 / 56.99 |
| Unique text, common substring | 343.44 / 342.18 | 357.98 / 343.83 | 134.70 / 118.32 | 142.64 / 142.76 |

The rare generated predicate selected one of 123 granules and read 8,192 rows.
A common hit can touch every granule. In a separate replay of 524,288 Scenar
rows, one injected `whoami` selected one of 64 granules. Median client times
fell from 18.82 to 10.34 ms and from 49.94 to 20.86 ms. A hit every 69 rows
kept all 64 granules. The index added 19.35 MB to a 2.84 MB field projection.
Its extra insert time cost the equivalent of 70 / 27 sparse queries per load.

## Native exact distinct

For direct single-field `value_count` over qualified integers/Bool, the
converter can use native keys with `uniqExact`. A million-row hot trial with
two CPUs, 4 GiB, two warmups and five rotating samples per route measured
**server** time. All queries read the full table and returned the expected
bucket/group/count tuples. [Eligibility](optimizations.md#maintained-paths)

| Value distribution | Canonical string keys, ms | Native exact keys, ms | Query memory, before → current |
|---|---:|---:|---:|
| Existing eight-pattern fixture | 172 | 142 | 3.57 → 3.40 MB |
| 10,000 values, four groups of 2,500 | 339 | 251 | 4.92 → 4.30 MB |
| One million unique values, one group | 585 | 268 | 105.57 → 46.82 MB |

## Timestamp pruning and direct sliding counts

The following hot trials use the same two-CPU, 4 GiB envelope, with a 1 GiB
query limit. Values are server median milliseconds over five rotating samples
after two warmups. A foldable clock cast exposes the timestamp order key.
The sliding count uses prefix counts and strict ASOF subtraction. It returned
4,095 trigger rows and reduced peak query memory from about 159 MB to 8 MB.
Only direct stateless counts without contribution evidence qualify.

| Workload | Before | Current | Rows read, before → current |
|---|---:|---:|---:|
| Timestamp-ordered million rows, 51 qualifying events | 79 | 24 | 1,000,000 → 8,192 |
| Timestamp-ordered million rows, recent 10,000 events | 68 | 21 | 1,000,000 → 16,960 |
| Complete bucket aggregation over the million rows | 116 | 113 | 1,000,000 → 1,000,000 |
| Direct count, 4,096 events, one-second sliding window | 1,820 | 145 | 4,096 → 8,192 |
| Direct count, 4,096 events, 4,096-second sliding window | 2,333 | 162 | 4,096 → 8,192 |

## Memory-policy diagnostic

On this pinned image the 1.5 GiB service started with `dirty_decay_ms=0`.
A hot native count over one million rows varied the service limit and allocator
policy, keeping two query threads and a 1 GiB query cap. The forced purge at
4 GiB reproduced most of the system CPU and minor page faults. Values are
server medians after two warmups and seven oracle-checked samples.

| Service condition | Server ms | User CPU ms | System CPU ms | Minor page faults |
|---|---:|---:|---:|---:|
| 1.5 GiB, default policy | 428 | 163.7 | 236.4 | 32,436 |
| 4 GiB, default policy | 119 | 132.3 | 15.4 | 1,099 |
| 4 GiB, forced immediate purge | 267 | 151.7 | 205.6 | 32,465 |

## Physical and execution profiles

In the 1.5 GiB hot trial, ordering a selective full-payload query by source
and time reduced median client latency from 796 / 804 ms to 55 / 52 ms.
A projection returned the same IDs and payloads in 34 / 29 ms. The layout
controls disabled automatic PREWHERE. Four rules sharing the same scan returned
all rule/occurrence/payload rows in 217 / 193 ms versus 456 / 394 ms individually.
The append-once preaggregation experiment counted three occurrences after a retry
where a fresh identity-aware scan counted two. [Experimental controls](qualification/sql-performance.md#staged-hot-promotion-checks)

## Iceberg source-window pruning

Flat and column-mapped native timestamps retain typed microsecond bounds in
generated SQL. Two fresh sessions compared that predicate with the prior
wrapped clock on 1,048,576 events in four unpartitioned files. Both versions
used two threads, a 512 MiB cap and a 30-second timeout on a 4 GiB/two-CPU
server with local S3. Two warmups and five rotating samples per route checked
all detection payloads or correlation findings and contribution identities.
Client median milliseconds include HTTP and JSON decoding.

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

Selective detection read one of 116 row groups (formerly all 116), reducing S3
read-buffer bytes from 32.72 to 4.20 MB and requests from 14 to 11. The eight
matching payloads were identical. All four files remained candidates. The empty
detection decoded zero groups. The after-data correlation still read its required
lookback. The 65.536-second window covered 6.25% of stored events. All 160 measured
queries passed, and eight deliberate duplicate-conflict controls refused.
All mixed benchmark matches also occurred on hot. Missing-statistics and full-span
controls checked completeness. [Runner-generated scans](qualification/sql-performance.md#runner-generated-iceberg-scans) · [File-level pruning](iceberg-optim.md#window-and-layout-qualification)

## Combined Iceberg catalog and concurrency

For 64 detections and an 8,192-event window, whole-catalogue client time fell
from 36.07 / 25.94 s for individual scans over interleaved files to 3.31 / 1.55 s
for clustered files, read pins and four concurrent 16-rule batches. Every route
returned all 62,651 rule/event matches. The HTTP/JSON clock included fresh source
checks and rule dispatch. Arrow completion, correlation evidence and publication
were outside it. [Per-route costs and physical reads](iceberg-optim.md#combined-million-event-catalog)
