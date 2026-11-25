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
| contains | 0.054 | 0.835 | 1.155 | 0.889 |
| prefix | 0.034 | 0.867 | 0.776 | 1.146 |
| suffix | 0.034 | 0.710 | 1.138 | 1.001 |
| numeric | 0.046 | 0.770 | 0.752 | 0.721 |
| explicit_null | 0.032 | 0.670 | 1.114 | 0.823 |
| empty_string | 0.045 | 1.048 | 1.267 | 0.928 |
| negation | 0.041 | 0.622 | 0.980 | 0.807 |

## Actual query execution

One million rows; client wall milliseconds, **median / p95**. This includes
HTTP and JSON decoding, excludes ingestion, and counts matching detections or
returns correlation buckets. A dash means excluded before timing.

| Case | RSigma → Antalya | pySigma → Antalya | ES\|QL | Lucene |
|---|---:|---:|---:|---:|
| array_member | 66.69 / 69.03 | — | — | 4.69 / 5.44 |
| cased | 77.81 / 83.31 | — | — | — |
| contains | 92.37 / 94.77 | 89.65 / 104.93 | 30.80 / 39.76 | 9.59 / 12.27 |
| count | 236.57 / 249.20 | — | 87.66 / 203.33 | — |
| distinct | 302.29 / 327.17 | — | 82.31 / 91.95 | — |
| empty_string | 39.97 / 42.27 | 36.07 / 48.52 | 18.13 / 28.70 | 4.95 / 6.36 |
| equal | 78.18 / 85.89 | — | 16.17 / 18.32 | 5.69 / 6.61 |
| explicit_null | 8.83 / 13.83 | 8.50 / 9.83 | 11.08 / 14.66 | 5.04 / 7.30 |
| negation | 56.76 / 66.01 | 38.96 / 58.06 | 15.06 / 16.91 | 4.76 / 6.10 |
| numeric | 4217.05 / 6045.45 | 13.81 / 14.28 | 15.78 / 42.32 | 4.88 / 5.81 |
| prefix | 75.20 / 84.74 | 118.18 / 144.59 | 25.83 / 35.17 | 8.56 / 23.92 |
| regex | 81.60 / 117.28 | 61.38 / 80.01 | — | — |
| suffix | 98.51 / 118.86 | 86.19 / 127.56 | 26.49 / 30.23 | 9.40 / 14.25 |
| uppercase_literal | 57.10 / 60.43 | — | 13.45 / 15.99 | 5.32 / 12.74 |

Substring case across sizes, median wall milliseconds:

| Rows | RSigma → Antalya | pySigma → Antalya | ES\|QL | Lucene |
|---:|---:|---:|---:|---:|
| 10,000 | 21.34 | 11.28 | 39.20 | 16.65 |
| 100,000 | 27.91 | 17.85 | 28.66 | 14.42 |
| 1,000,000 | 92.37 | 89.65 | 30.80 | 9.59 |

## Interpretation

The numeric comparison is a clear optimization target: its RSigma query takes
about 4.22 seconds versus 13.81 milliseconds for pySigma on the same Antalya
fixture. This is an observed query cost, not a profiled root cause or a reason
to weaken exact numeric semantics.

Conversion and execution are different costs. The tables compare the same
admitted logical cases, but the generated SQL and physical access paths differ.
Antalya uses MergeTree ordered by occurrence ID; Elasticsearch has keyword and
numeric indexes with an explicit lowercase multifield for ordinary caseless matching.
Both services have two CPU quotas and 1,536 MiB memory; Antalya queries use at most
two threads and 1 GiB, while Elasticsearch has a 768 MiB heap.
Query/result caches are disabled; OS/page caches remain warm. Queries run
sequentially on a shared AMD Ryzen 5 PRO 4650U host (12 logical CPUs, about
14.8 GiB RAM), without CPU pinning; the starting one-minute load was 10.87.
The repeated eight-pattern dataset is highly compressible; selected distinct values number at most two per
group. Seven samples do not establish a stable tail-latency distribution.

These timings cover neither every Sigma modifier/correlation kind nor Iceberg
performance, continuous ingestion, concurrency, durable replay scheduling or
cold starts. They do not reproduce the original large event dataset discussed
in `tests.txt`. Functional limits remain in the [support matrix](rule-support.md).
