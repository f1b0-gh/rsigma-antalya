# Performance comparison

The maintained converter is measured on **hot MergeTree**, using one local Antalya
26.6.8.20004 server per session. pySigma 1.5.1 uses ClickHouse backend 1.1.1 and
Elasticsearch backend 2.1.1; Elasticsearch is 9.5.6. These measurements do not use
Iceberg or Antalya swarm. Separate cold and combined-source probes live in the
[experimental laboratory](../experimental/sql-performance/README.md).

The [standard harness](../tests/performance/README.md) covers 19 cases. The
[hot audit](../experimental/sql-performance/README.md#storage-profiles) focuses on
16 cases: 11 standard cases plus five numeric simplification witnesses. It retains
exact sources, binary hashes, schemas, generated SQL, raw samples, plans, query IDs,
server CPU/read/memory counters and part/merge state. Two fresh sessions each cover
0/10k/100k/1M rows, with seven rotating samples after two warmups. Parsing/conversion
is timed separately from execution, excluding process startup and JSON transport.

## Result admission

Every measured query matches its oracle. Detection controls compare exact event
identities; correlations compare bucket/group/count triples. Scaled detection
queries count matches, while correlations return buckets. Counts do not establish
complete alert/evidence serialization throughput. Identical SQL/settings share one
explicitly aliased series, including unchanged string/count routes.

The standard admission fixture retains **63 of 76** route/case combinations:
RSigma 19, pySigma CH 13, ES|QL 16 and Lucene 15. Its generic SQL/settings/warnings
are byte-identical after this change. The other combinations remain excluded:

- pySigma CH misses some case variants, admits an extra `cased` value, rejects the
  native array query, and omits the correlation bucket. A cross-bucket witness
  confirms that its global aggregation is not equivalent.
- Elasticsearch routes refuse `cased` and miss the anchored-regex oracle. ES|QL
  array membership raises a multi-value warning; Lucene refuses correlation conversion.
- ES|QL passes these complete fixed buckets, but a separate sliding-boundary witness
  differs. Its timings do not establish general Sigma correlation equivalence.

## Hot execution results

One million events; client wall **median milliseconds, session A / session B**,
including HTTP and decoding, excluding ingestion. A dash means exclusion. The
qualified path receives observed `Value: Int64` metadata; strings and correlations
still retain their current generic normalization. Handwritten native correlations
are diagnostic references for this fixture's unique events and one complete bucket,
not replacements for general window/chain SQL.

| Case | Qualified RSigma | pySigma CH | Native diagnostic | ES\|QL | Lucene |
|---|---:|---:|---:|---:|---:|
| contains | 108.92 / 82.22 | 104.76 / 81.81 | 96.32 / 76.29 | 22.35 / 16.92 | 11.27 / 6.92 |
| numeric | 28.27 / 21.18 | 27.63 / 20.03 | 29.26 / 21.56 | 19.33 / 13.65 | 5.91 / 4.76 |
| numeric_float | 38.98 / 32.23 | 35.54 / 31.88 | 32.23 / 25.55 | 17.61 / 12.86 | 7.12 / 5.12 |
| numeric_list | 32.90 / 25.70 | 31.41 / 28.39 | 36.53 / 29.87 | 18.05 / 16.33 | 7.29 / 6.38 |
| numeric_mixed_list | 89.34 / 54.52 | 41.70 / 24.04 | 42.79 / 26.82 | 32.62 / 14.26 | 14.86 / 5.73 |
| numeric_negated_list | 40.40 / 33.39 | 36.68 / 31.38 | 40.66 / 27.50 | 24.84 / 20.93 | 23.56 / 16.65 |
| numeric_all_list | 9.03 / 6.85 | 7.27 / 6.22 | 7.76 / 6.65 | 10.01 / 8.08 | 7.82 / 5.82 |
| count | 418.58 / 340.30 | — | 209.53 / 170.93 | 53.88 / 52.95 | — |
| distinct | 432.96 / 426.37 | — | 239.35 / 180.66 | 53.22 / 51.26 | — |

For `numeric`, qualified execution improves **2.18× / 2.32×** over the preceding
qualified converter and is **1.02× / 1.06×** pySigma CH time. Integer lists improve
**2.69× / 2.82×**. Impossible scalar conjunctions fold to a guarded false predicate.
Mixed floating lists improve but still take **2.14× / 2.27×** pySigma CH time;
short mixed lists and correlations also retain substantial gaps. Empty/small-table
costs do not improve universally. There is no general parity claim.

Elasticsearch remains faster on these indexed searches: for example, numeric
ES|QL takes 19.33 / 13.65 ms and Lucene 5.91 / 4.76 ms, versus 28.27 / 21.18 ms
for qualified RSigma. Elasticsearch has numeric/keyword indexes and lowercase
multifields. The reference MergeTree is ordered by occurrence ID and scans every
row for these predicates. This compares different physical access paths.

## What the hot audit establishes

- **Generic expression overhead precedes row processing.** On an empty table,
  numeric server medians are 35 / 32 ms for generic SQL, 7 / 6 ms for qualified
  SQL and 5 / 4 ms for native SQL. At 1M, all three read the same 8 MB; server
  medians are 81 / 65, 25 / 18 and 26 / 19 ms respectively. Disk-read counters
  are below 0.5 ms. CPU, including system CPU, dominates these warm scans.
- **Key visibility matters.** On a separate 1M-distinct-value table ordered by
  `Value`, the preceding cast reads all 1M rows. The current predicate reads
  **576 rows, one of 123 marks**, matching pySigma's pruning. Range latency falls
  from 105.22 / 69.42 ms to **16.95 / 9.14 ms**; pySigma takes 13.00 / 8.46 ms.
  The converter preserves key access; it does not choose a production ordering key.
- **HTTP is not the main explanation.** After consolidation, the native-client
  diagnostic still records generic medians of 87 / 78 ms versus qualified
  22 / 23 ms. It bypasses HTTP/JSON but shares the server container quota.
- **Fewer parts alone do not give a stable gain.** Consolidating seven parts to one
  costs 530 / 625 ms. Qualified numeric latency changes from 28.27 to 21.60 ms
  in A, but from 21.18 to 28.12 ms in B. Shared-host variation remains visible;
  this does not justify routine `OPTIMIZE FINAL`.
- **Correlations need further specialization.** Count SQL is unchanged and takes
  412 / 336 ms server time versus 205 / 167 ms for the restricted native witness.
  Both read the same 29.3 MB. Empty-table count already costs 51 / 46 ms versus
  7 / 6 ms. The image is optimized, with no sanitizer flag in its build options.
  High system CPU and minor page faults also warrant allocation profiling.

Query-plan optimization and processor timings are retained, but neither measures
all analysis/preparation. Processor intervals overlap; they are not summed into a
wall duration. The Memory-table diagnostic is a separate storage profile, not a
hot MergeTree result. The [hot design contract](clickhouse.md#hot-mergetree-design-contract)
covers typed columns, ordering, PREWHERE, ingestion and correlation-state boundaries.

## Scope and remaining limits

Each service has a two-CPU quota and 1,536 MiB RAM; Antalya queries use at most two
threads and 1 GiB, and Elasticsearch has a 768 MiB heap. Query/result, condition,
uncompressed and filesystem caches are disabled where configured by the harness;
OS pages, mark caches and default expression-compilation caches can remain warm.
The shared Ryzen 5 PRO 4650U host has 12 logical CPUs and about 14.8 GiB RAM,
without CPU pinning. Nearest-rank p95 is the maximum of seven samples, not a stable
tail-latency estimate. Raw p95, resource counters and preparation costs stay in
ignored local evidence.

The fixture repeats eight patterns, is highly compressible, and places events
inside one complete bucket. It does not establish production ordering keys,
concurrency, continuous-ingestion latency, arbitrary late arrivals, cold starts,
Iceberg latency or end-to-end runner throughput. It does not recreate the original
large event dataset discussed in `tests.txt`.

Qualified integer simplification retains schema preflight, runtime drift guards,
NULL semantics and bounded optimization budgets. Floating tolerance, arrays, JSON
and explicit field states keep their supported paths; see the
[backend contract](clickhouse.md#numeric-sql-specialization) and
[functional support matrix](rule-support.md). Further gains require qualified
string/group normalization and proven correlation specializations, plus physical
layouts measured against real filters. Incremental-state prototypes remain
experimental until their replay, expiry and complete-alert contracts are qualified.
