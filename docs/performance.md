# Performance comparison

Pinned comparison: optimized RSigma on Antalya 26.6.8.20004; pySigma 1.5.1 with
ClickHouse backend 1.1.1 and Elasticsearch backend 2.1.1; Elasticsearch 9.5.6.
Use the [reproducible harness](../tests/performance/README.md) for setup, schemas,
image digests and methodology. Python is CPython 3.13.13. Raw queries, samples and
execution evidence remain in ignored `local/`. These are bounded synthetic
workloads on a shared host, not production throughput measurements.

## Result admission

All 14 RSigma cases match the independent control-event identities or exact
correlation bucket/group/count triples. Of the 56 case/route combinations,
43 pass admission: RSigma 14, pySigma ClickHouse 8, ES|QL 11 and Lucene 10.
All 129 admitted scale/case/route measurements pass their scaled oracles
(three sizes, seven samples each: 903 recorded queries, plus 258 warmups).
Conversion has 25 samples after three warmups; query execution has seven samples
after two warmups. Nearest-rank p95 equals the maximum with seven samples.

Excluded cases are properties of these pinned backends, mappings and fixtures:

- pySigma ClickHouse: equality and uppercase equality miss a case variant;
  `cased` admits an extra value; native array membership errors. Its correlation
  output lacks a time bucket; the cross-bucket witness also shows global aggregation.
- Both Elasticsearch routes refuse `cased` and miss the anchored regex oracle.
  ES|QL array membership emits a multi-value evaluation warning, which is refused.
  Lucene conversion refuses count and distinct correlations.
- ES|QL passes the fixed-bucket count/distinct cases. The separate sliding-window
  boundary witness differs; it is never timed as equivalent sliding SQL.

## Parse and conversion

Median milliseconds for the seven cases admitted on every route. Parsing and
backend construction are included; process startup and JSON transport are excluded.
No ratio is computed from unsupported or semantically different output.

| Case | RSigma | pySigma CH | pySigma ES\|QL | pySigma Lucene |
|---|---:|---:|---:|---:|
| contains | 0.050 | 1.348 | 1.588 | 1.750 |
| prefix | 0.069 | 1.450 | 1.609 | 1.650 |
| suffix | 0.056 | 1.394 | 1.494 | 1.378 |
| numeric | 0.080 | 1.456 | 1.752 | 1.833 |
| explicit_null | 0.039 | 0.765 | 1.035 | 1.458 |
| empty_string | 0.050 | 1.091 | 1.589 | 1.496 |
| negation | 0.067 | 1.262 | 1.131 | 1.368 |

## Actual query execution

One million rows; client wall milliseconds, **median / p95**. This includes
HTTP and JSON decoding, excludes ingestion, and counts matching detections or
returns correlation buckets. A dash means excluded before timing.

| Case | RSigma → Antalya | pySigma → Antalya | ES\|QL | Lucene |
|---|---:|---:|---:|---:|
| array_member | 118.48 / 134.27 | — | — | 6.01 / 6.51 |
| cased | 71.00 / 83.06 | — | — | — |
| contains | 90.65 / 103.07 | 91.35 / 107.13 | 24.72 / 50.14 | 8.09 / 22.28 |
| count | 354.36 / 420.67 | — | 103.49 / 452.79 | — |
| distinct | 531.14 / 584.48 | — | 91.62 / 97.44 | — |
| empty_string | 58.30 / 61.54 | 55.38 / 62.03 | 25.19 / 39.88 | 6.15 / 9.07 |
| equal | 67.76 / 78.05 | — | 18.10 / 30.53 | 6.42 / 8.53 |
| explicit_null | 15.43 / 17.60 | 14.84 / 15.87 | 17.48 / 22.77 | 5.82 / 8.64 |
| negation | 87.21 / 104.92 | 59.00 / 62.73 | 23.14 / 26.30 | 7.13 / 8.13 |
| numeric | 234.91 / 261.85 | 33.85 / 37.22 | 25.08 / 40.98 | 8.36 / 14.74 |
| prefix | 78.05 / 89.01 | 118.13 / 129.96 | 20.66 / 35.13 | 7.77 / 25.27 |
| regex | 74.24 / 93.84 | 91.19 / 94.61 | — | — |
| suffix | 74.97 / 86.82 | 56.13 / 86.25 | 20.84 / 40.44 | 10.29 / 13.42 |
| uppercase_literal | 89.35 / 94.24 | — | 21.17 / 26.32 | 8.22 / 11.61 |

Substring case across sizes, median wall milliseconds:

| Rows | RSigma → Antalya | pySigma → Antalya | ES\|QL | Lucene |
|---:|---:|---:|---:|---:|
| 10,000 | 35.33 | 22.46 | 62.97 | 35.49 |
| 100,000 | 34.98 | 25.16 | 31.41 | 10.06 |
| 1,000,000 | 90.65 | 91.35 | 24.72 | 8.09 |

## Native numeric predicates

Physical Int8–Int64, UInt8–UInt64 and Float32/Float64 columns now bypass
text parsing and Dynamic boxing. Integers retain exact comparisons; Nullable
and LowCardinality wrappers keep their existing semantics. String and JSON
coercion still use the general path. Real engine-plan regressions verify that
the parser and Dynamic actions disappear with short-circuiting disabled.

Paired numeric comparison on the same one-million-row table and service:
baseline SQL generated at commit `fff9590c64aa`, current SQL, and pySigma SQL.
Each returns exactly 375,000 matches. Two warmups and seven samples use rotating
route order; this isolates the SQL change from differences between engine instances.

| Numeric SQL | Median ms | p95 ms |
|---|---:|---:|
| Before optimization | 6764.39 | 7388.99 |
| Current RSigma | 224.49 | 271.81 |
| pySigma ClickHouse | 32.73 | 40.12 |

The ratio of paired median wall times is **30.1×** for this fixture.
The paired timings are a separate series from the general table above. They
do not establish a universal speedup, particularly for String/JSON inputs.

## Interpretation

Conversion and execution are different costs. The tables compare the same
admitted logical cases, but the generated SQL and physical access paths differ.
Antalya uses MergeTree ordered by occurrence ID; Elasticsearch has keyword and
numeric indexes with an explicit lowercase multifield for ordinary caseless matching.
Both services have two CPU quotas and 1,536 MiB memory; Antalya queries use at most
two threads and 1 GiB, while Elasticsearch has a 768 MiB heap.
Query/result caches are disabled; OS/page caches remain warm. Queries run
sequentially on a shared AMD Ryzen 5 PRO 4650U host (12 logical CPUs, about
14.8 GiB RAM), without CPU pinning; the starting one-minute load was 20.55.
The repeated eight-pattern dataset is highly compressible; selected distinct values number at most two per
group. Seven samples do not establish a stable tail-latency distribution.

These timings cover neither every Sigma modifier/correlation kind nor Iceberg
performance, continuous ingestion, concurrency, durable replay scheduling or
cold starts. They do not reproduce the original large event dataset discussed
in `tests.txt`. Functional limits remain in the [support matrix](rule-support.md).
