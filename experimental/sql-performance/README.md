# Experimental SQL performance probes

This laboratory tests 42 performance opportunities without changing the production
RSigma converter. It separates predicate simplification, physical data design,
correlation reuse, execution settings, Iceberg reads and SQL/Rust execution.
The [production benchmark](../../tests/performance/README.md) remains the source
for general RSigma/pySigma comparison and backend admission rules.

## Run

Use the pinned Python environment from `tests/performance/requirements.txt`,
Docker, and the optimized `tests/performance` converter executable. Build it
as documented in the production benchmark, or reuse a hash-verified executable
from the same source revision. Set `RSIGMA_PROBE` to its absolute path. Output
folders must be new and belong under ignored `local/`.

```sh
python -m unittest discover -s experimental/sql-performance -p 'test_*.py'
python experimental/sql-performance/run.py --rust "$RSIGMA_PROBE" \
  --ids 1,2,3,4,5,6,7,8,9,10 --output local/sql-logical
python experimental/sql-performance/run.py --rust "$RSIGMA_PROBE" \
  --ids 11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38 \
  --output local/sql-physical
rustc --edition=2024 -D warnings -C opt-level=3 -C strip=symbols \
  experimental/sql-performance/hybrid.rs -o local/sql-hybrid
python experimental/sql-performance/run_host.py --rust "$RSIGMA_PROBE" \
  --hybrid "$PWD/local/sql-hybrid" --output local/sql-host
python experimental/sql-performance/run_iceberg.py --output local/sql-iceberg
```

Run campaigns sequentially to reduce contention. Each defaults to two fresh
sessions, eight admission events, then 10k/100k/1M events; measured SQL uses two
warmups and seven samples with rotating route order. Every sample must match its
oracle. Owned services have bounded memory/CPU and are removed on exit. No shared
images or unrelated directories are pruned. The small Rust probe has no dependencies.

## Storage profiles

The hot audit compares two converter binaries against pySigma and handwritten
fixture-specific SQL, retaining query IDs, server CPU/read/memory counters,
part/merge state and processor profiles. It also isolates native transport,
charged part consolidation, a Memory-table diagnostic and selective primary-key
pruning. Every timed result passes its oracle; identical SQL/settings share one
explicitly aliased sample series.

```sh
python experimental/sql-performance/audit_hot.py \
  --baseline "$RSIGMA_BASELINE" --rust "$RSIGMA_PROBE" \
  --output local/hot-audit
```

`RSIGMA_BASELINE` is a hash-verified optimized converter from the comparison revision.
Defaults are two fresh sessions, 0/10k/100k/1M rows and seven samples after two
warmups. Native correlation queries are restricted to this fixture's complete
bucket and unique events; they are diagnostic lower-complexity references, not
general replacements for generated correlation SQL. The
[hot design contract](../../docs/clickhouse.md#hot-mergetree-design-contract)
defines production integration boundaries.

| Measurements | Storage and execution |
|---|---|
| Probes 1–38 and SQL in 42 | Hot MergeTree tables, one local query server; physical layouts vary only when explicitly tested |
| Probe 39 | Host compilation cache; no storage-query speed claim |
| Probe 40 | Cold Iceberg snapshots: Parquet files over local S3-compatible RustFS, with a REST catalogue |
| Probe 41 | Hot MergeTree plus the same cold Iceberg snapshot, with checked identical overlap |

All query engines run locally in bounded containers, without Antalya swarm
execution. “Cold” identifies the Iceberg storage tier, not a cold OS cache:
measurements include warmups. Local S3 transport does not reproduce a production
object store's latency. File/row-group pruning and combined-source filtering are
separate from MergeTree primary-key pruning; gains cannot be transferred between
these profiles without measurement.

## Results

On the controlled Int64 fixture at one million events, the native predicate
prototype is **3.0–3.3× faster** than generic RSigma SQL across two paired sessions,
and within 3% of pySigma ClickHouse. Shared-expression aliases and the two tested
optimizer settings show no repeatable gain. These are query timings on validated
immutable synthetic sources. They measure standalone probes; maintained backend
results are reported separately in the [performance comparison](../../docs/performance.md).

Live integer/NULL/list qualification passes **428 cases**, with **20 expected
parser refusals** for literals outside Sigma's integer domain. Fresh Elastic
admission retains 16/19 ES|QL and 15/19 Lucene cases; refused or non-equivalent
cases are excluded. Detailed per-opportunity results and costs remain under
ignored `local/`.

## Coverage

| IDs | Implemented probe | Boundary |
|---|---|---|
| 1–8 | Integer contradictions, ranges, casts, dead branches, scalar strings, mixed/all lists, negation | Validated scalar profiles; mixed floats only in the small exact integral domain; ASCII text fixture |
| 9–10 | Shared expressions and individual optimizer settings | Measures actual engine behavior, including no change |
| 11–17 | Extracted fields, normalized text, presence states, grouping keys, deferred payloads, projections, early filtering | Preparation/storage costs separate; missing, NULL and empty remain distinct |
| 18–24 | Sort keys, projections, PREWHERE, Bloom/text indexes, regex prefilter, multi-search | Selective synthetic distributions; index creation alone does not establish use |
| 25–31 | Shared scans/selections, filtered windows, direct fixed-window count, shared sorts, reused child state, deferred evidence | Complete fixed buckets; 29/31 measure aggregate witnesses, not full alert equivalence |
| 32–33 | Exact preaggregation and insert-maintained count state | Immutable buckets and append-once delivery; 33 records plain versus maintained batch insertion costs; no replay, late-arrival or checkpoint support |
| 34–38 | Threads, block size, expression JIT, condition cache, JSON/TSV transport | Same engine resource cap; warmed JIT/cache reported separately from admission executions; transport probe returns one count |
| 39 | Process-local compilation cache | Key includes rule, binary and options; result copies remain charged; process startup included in uncached path |
| 40–41 | Iceberg/Parquet reader settings and hot/cold branch filtering | Local RustFS/REST catalogue; four unpartitioned files, pinned snapshot, identical overlap; automatic pruning can already apply in the baseline; no partition-evolution/delete claim |
| 42 | SQL prefilter followed by a Rust residual predicate | One Int64 predicate; includes HTTP bytes, decoding and subprocess cost; additional host resources, no general Sigma interpreter |

Each report retains SQL/settings, qualification failures, raw samples, medians,
nearest-rank p95, plans and available query-log counters. Preparation and stored
bytes are separate from query latency. Never assign a speed ratio to a failed
route or compare different workloads. An exact count oracle proves the measured
count, not complete alert/evidence serialization. Seven samples do not establish
production tail latency.

To audit complete two-session coverage and produce a local per-opportunity table:

```sh
python experimental/sql-performance/summarize.py --logical local/sql-logical \
  --physical local/sql-physical --host local/sql-host --iceberg local/sql-iceberg \
  --output local/sql-results
```

Detailed hypotheses, per-probe outcomes and execution evidence belong in ignored
`local/sql-experiments/`; they are not production support promises. Running the laboratory never changes backend behavior. The maintained backend
integrates qualified numeric simplification separately, with schema guards and
regression tests; see its [current limits and measurements](../../docs/performance.md).
Storage layout and persistent-state prototypes remain experimental.
