# Performance comparison

Pinned comparison: RSigma on Antalya 26.6.8.20004; pySigma 1.5.1 with
ClickHouse backend 1.1.1 and Elasticsearch backend 2.1.1; Elasticsearch 9.5.6.
The [reproducible harness](../tests/performance/README.md) records schemas, image
digests, generated queries, source hashes, raw samples and engine response statistics.
These are bounded synthetic workloads on a shared host, not production throughput.

## Result admission

All **19 RSigma cases** match independent control-event identities or exact
correlation bucket/group/count triples. **63 of 76** case/route combinations pass:
RSigma 19, pySigma ClickHouse 13, ES|QL 16 and Lucene 15. The remaining combinations
are 4 conversion refusals, 4 engine errors and 5 semantic mismatches; none is timed.
All **189** admitted scale/case/route measurements pass their scaled oracles
(10k/100k/1M events; 1,323 recorded queries plus 378 warmups). Conversion uses
25 samples after three warmups; execution uses seven after two. Nearest-rank p95
is the maximum with seven samples, not a stable tail-latency estimate.

Exclusions apply to these pinned backends, mappings and fixtures:

- pySigma ClickHouse misses case variants for equality/uppercase equality, admits
  an extra `cased` value and errors on native array membership. Its correlation
  output omits the bucket; a separate cross-bucket witness shows global aggregation.
- Both Elasticsearch routes refuse `cased` and miss the anchored-regex oracle.
  ES|QL array membership raises a multi-value warning, which the harness refuses.
  Lucene refuses count/distinct correlation conversion.
- ES|QL passes fixed-bucket count/distinct admission. A separate sliding-boundary
  witness differs, so those timings do not establish sliding-window equivalence.

## Parse and conversion

Median milliseconds for the 12 cases admitted on every route. Parsing and backend
construction are included; process startup and JSON transport are excluded.

| Case | RSigma | pySigma CH | pySigma ES\|QL | pySigma Lucene |
|---|---:|---:|---:|---:|
| contains | 0.050 | 1.293 | 1.489 | 1.424 |
| empty_string | 0.033 | 0.584 | 0.775 | 0.704 |
| explicit_null | 0.025 | 0.519 | 0.573 | 0.644 |
| negation | 0.043 | 0.615 | 0.964 | 0.857 |
| numeric | 0.047 | 0.659 | 0.842 | 0.815 |
| numeric_all_list | 0.047 | 0.752 | 0.822 | 0.932 |
| numeric_float | 0.091 | 1.051 | 0.825 | 0.842 |
| numeric_list | 0.052 | 1.156 | 0.789 | 1.039 |
| numeric_mixed_list | 0.057 | 0.819 | 0.721 | 0.947 |
| numeric_negated_list | 0.121 | 0.768 | 0.858 | 0.906 |
| prefix | 0.061 | 1.109 | 1.410 | 1.321 |
| suffix | 0.035 | 0.769 | 1.090 | 0.963 |

## Actual query execution

One million events; client wall milliseconds, **median / p95**, including HTTP
and result decoding, excluding ingestion. Detection queries count matches;
correlations return buckets. A dash marks exclusion before timing. RSigma here
uses automatic physical-type dispatch, without optional schema specialization.

| Case | RSigma → Antalya | pySigma → Antalya | ES\|QL | Lucene | RSigma / pySigma CH median |
|---|---:|---:|---:|---:|---:|
| array_member | 112.44 / 129.10 | — | — | 6.31 / 10.05 | — |
| cased | 73.42 / 76.18 | — | — | — | — |
| contains | 94.76 / 111.21 | 104.67 / 114.98 | 18.62 / 38.89 | 9.17 / 14.07 | 0.91× |
| count | 503.19 / 568.63 | — | 81.06 / 374.42 | — | — |
| distinct | 541.10 / 635.65 | — | 85.53 / 110.73 | — | — |
| empty_string | 67.84 / 82.65 | 60.71 / 74.62 | 31.09 / 37.21 | 7.05 / 11.35 | 1.12× |
| equal | 89.76 / 92.30 | — | 17.90 / 21.00 | 5.05 / 6.76 | — |
| explicit_null | 21.25 / 26.90 | 16.06 / 18.33 | 15.93 / 26.12 | 6.94 / 13.58 | 1.32× |
| negation | 82.37 / 93.98 | 62.50 / 68.72 | 23.90 / 33.35 | 7.25 / 29.62 | 1.32× |
| numeric | 97.62 / 105.40 | 28.01 / 29.81 | 24.79 / 30.31 | 7.60 / 8.49 | 3.49× |
| numeric_all_list | 264.82 / 310.97 | 8.83 / 12.40 | 16.39 / 20.87 | 9.29 / 24.50 | 29.99× |
| numeric_float | 108.03 / 112.77 | 34.57 / 37.32 | 17.25 / 23.22 | 6.37 / 9.28 | 3.12× |
| numeric_list | 118.02 / 128.80 | 33.92 / 44.92 | 20.16 / 35.69 | 8.33 / 9.10 | 3.48× |
| numeric_mixed_list | 293.80 / 377.97 | 43.90 / 67.27 | 28.89 / 34.10 | 10.71 / 12.15 | 6.69× |
| numeric_negated_list | 127.04 / 144.01 | 35.61 / 40.18 | 28.11 / 35.92 | 17.02 / 35.51 | 3.57× |
| prefix | 95.58 / 110.00 | 170.72 / 177.99 | 20.00 / 31.15 | 7.47 / 9.16 | 0.56× |
| regex | 79.07 / 92.87 | 82.92 / 90.55 | — | — | 0.95× |
| suffix | 98.00 / 112.13 | 99.19 / 110.94 | 23.18 / 47.69 | 9.64 / 16.34 | 0.99× |
| uppercase_literal | 81.21 / 91.17 | — | 17.15 / 23.80 | 7.03 / 9.41 | — |

## Numeric SQL simplification

Typed scalar predicates avoid unused numeric lanes and singleton array bindings.
Exact integer lists use native membership while mixed float/integer and array
quantifiers preserve their existing semantics. The optional validated-schema path
omits generic coercion SQL and retains a type-drift guard. It requires schema
preflight, including for empty tables; see the [backend contract](clickhouse.md).

Paired runs alternate routes on the same service and dataset, checking every
sample. Baseline SQL is from `b5b762aa031d`; both runs use two warmups and seven
samples. The repeated numeric values produce exactly 375,000 matches at 1M.

| Session | Events | Baseline ms | Current generic ms | Validated schema ms | pySigma CH ms |
|---|---:|---:|---:|---:|---:|
| Main | 10,000 | 45.34 | 43.92 | 12.92 | 12.76 |
| Main | 100,000 | 62.09 | 50.95 | 19.17 | 13.31 |
| Main | 1,000,000 | 191.95 | 75.78 | 60.32 | 25.36 |
| Repeat | 10,000 | 57.39 | 55.38 | 17.27 | 11.78 |
| Repeat | 100,000 | 86.33 | 64.32 | 30.32 | 17.14 |
| Repeat | 1,000,000 | 245.07 | 99.69 | 69.76 | 33.55 |

At 1M the generic improvement is **2.53× / 2.46×** across the two sessions;
its remaining gap to pySigma is **2.99× / 2.97×**. Validated-schema SQL narrows that
gap to **2.38× / 2.08×**. The stretch target of 2× is not consistently reached.
At 10k, generic improvement is small: residual parsing/planning and transport
costs matter, although their individual durations were not independently measured.

Generated numeric SQL sizes: baseline **5,846 bytes**, generic **5,781**, validated
schema **221**, pySigma **37**. EXPLAIN actions/pipelines and server elapsed/read
counters are retained. Analyzer-only timing and query-log counters are unavailable;
client and server clocks are not subtracted to invent them. The repeat run also
records a hand-written native diagnostic (27.88 ms at 1M), not a converter result.

## Higher-cardinality integer lists

A separate table contains one million **distinct** Int64 values. Lists select
every third value, with exact identity admission and count checks on every sample.
These timings are a different workload from the repeated eight-pattern fixture.

| List size | Baseline ms | Generic ms | Validated schema ms | pySigma CH ms | Generic SQL bytes |
|---:|---:|---:|---:|---:|---:|
| 1 | 399.91 | 210.67 | 170.05 | 115.84 | 5,777 |
| 8 | 1829.01 | 223.72 | 197.12 | 76.02 | 6,515 |
| 64 | 8178.84 | 177.91 | 132.98 | 61.33 | 7,109 |
| 512 | memory refusal | 187.37 | 136.51 | 69.68 | 13,019 |

The length-512 baseline exceeds the 1 GiB query memory cap during admission
in both the initial run and fresh-service retry. It is excluded without raising
limits or assigning a speed ratio. A repeated length-64 run gives baseline/current
medians of 7,562 / 162 ms, confirming the direction of the first result.
No adaptive list-length threshold is introduced. A separate 5,500-literal
engine regression verifies exact results under the default 262,144-byte query
limit; literals use one Int128 type anchor instead of repeating per-value casts.

## Interpretation and limits

Antalya uses MergeTree ordered by occurrence ID. Elasticsearch uses keyword and
numeric indexes, with an explicit lowercase multifield for ordinary caseless
matching: its timings compare a different physical access path. Each service has
a two-CPU quota and 1,536 MiB RAM; Antalya queries allow two threads and 1 GiB,
and Elasticsearch has a 768 MiB heap. Query/result caches are disabled; OS/page
caches remain warm. The shared AMD Ryzen 5 PRO 4650U host has 12 logical CPUs
and about 14.8 GiB RAM, without CPU pinning. Background load varies.

Fifteen case/size medians that looked more than 10% slower than the previous
run were rechecked with rotating before/current queries. All fifteen generated
byte-identical SQL; the paired samples retain timing variation, including one
ratio above 1.10. They provide no evidence of a generator-induced regression.

The main dataset repeats eight patterns and is highly compressible. Its count
and distinct correlations cover fixed complete buckets with at most two selected
distinct values per group. Broader correlation kinds, windows and boundaries
belong to the functional [support matrix](rule-support.md), not these timings.

These results do not measure Iceberg performance, continuous ingestion, concurrency,
durable replay scheduling or cold starts, and do not recreate the original large
event dataset discussed in `tests.txt`. There is no universal pySigma parity claim.

The [experimental SQL laboratory](../experimental/sql-performance/README.md)
measures isolated alternatives, including physical layouts, actual Iceberg and
SQL/Rust execution. Its narrower prototypes are separate from the results above.
