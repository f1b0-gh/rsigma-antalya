# Sigma conversion and execution comparison

The harness compares RSigma and pinned pySigma converters, then executes their
queries on a local hot MergeTree table or Elasticsearch index. For Iceberg use
the [matched storage comparison](sql-performance.md#matched-hot-iceberg-and-elasticsearch-comparison),
which reuses the converters, data and output oracles.

The RSigma routes explicitly select `distinct_mode=exact`; Elasticsearch
`COUNT_DISTINCT` remains approximate. The small-set oracle verifies the measured
fixture, not a general estimation bound. See the [current results](../performance.md)
and the separate [HLL measurements](../optimizations.md#distinct-cardinality-policy).

Conversion time includes parsing and backend construction. Query time includes
HTTP and JSON decoding; process startup and ingestion are outside those intervals.

## Run

Requires Linux, Docker, uv, the repository Rust toolchain and a prepared upstream
checkout (`python3 scripts/upstream.py prepare`). The current CPython 3.13 lock
uses pySigma 2.5.0 with the Elasticsearch 2.3.0 and ClickHouse 1.1.1 backends.
The [published comparison](../performance.md#dataset-physical-access-and-timing-contract)
used older versions. Record the lock and generated queries with any new measurements.

CI checks the hash-locked wheels in a clean Python 3.13 environment. It compares
the pip installation report with both pin files and reads dependency edges from
the installed wheel metadata. After the benchmark tests pass on `main`, an
isolated job submits that snapshot to GitHub for `tests/performance/requirements.txt`.
This keeps Dependabot's graph in sync even when the automatic Python scan misses
a lock update. Pull requests validate the report without publishing it.

```sh
uv venv --python 3.13.13 local/performance-venv
uv pip sync --python local/performance-venv/bin/python \
  --require-hashes tests/performance/requirements.txt
cargo build --release --locked --manifest-path tests/performance/Cargo.toml
local/performance-venv/bin/python tests/performance/run.py \
  --rust tests/performance/target/release/rsigma-performance \
  --output local/performance-run
```

If `CARGO_TARGET_DIR` is set, adjust `--rust` to its release binary. The output
path must be new. Use `--sizes '' --conversion-repeats 1` for qualification only.
Unit tests: `local/performance-venv/bin/python -m unittest discover -s tests/performance`.
The service image digests are pinned in `services.py`; Docker downloads them if
absent. Each run owns an internal network and two disposable containers, with
no host ports. Cleanup retains borrowed images and unrelated services. A hard
process kill may require removing the exact resource names in `services.json`.

## Workload and admission

Four routes: RSigma→Antalya, pySigma→Antalya, pySigma→Elasticsearch ES|QL and
pySigma→Elasticsearch Lucene DSL. Nineteen cases cover equality, substring,
prefix/suffix, case, anchored regex, integers, array membership, null, empty,
negation, integer/float and mixed/all/negated numeric lists, and fixed-window
count/distinct correlations. Coverage is limited to these workloads and storage profiles.

Eight original events provide independent expected identities; larger datasets
repeat these patterns with unique occurrence IDs and bounded group sizes.
Selected distinct-count inputs have at most two values per group; this does not
qualify arbitrary high-cardinality estimates.
Qualification checks exact detection IDs and correlation bucket/group/count
triples. Separate cross-bucket and sliding-window counterexamples prevent
window-incompatible routes from entering correlation timings. Every measured
sample must match its independent scaled count/group oracle. Conversion
refusals, engine errors and semantic mismatches are recorded separately and
excluded from speed comparisons; generated predicates are not repaired.

RSigma generates a separate `countIf` query for detection counts using the
[trusted pipeline](../../tests/performance/detection-count.yml). The eight-event control checks its
scalar result alongside the matching IDs from the ordinary event query.
`--no-direct-count` reproduces the wrapped-row profile. Conversion timings
describe the ordinary query. The paired numeric comparison keeps its common
row-query wrapper for prior converter binaries.

The benchmark driver accepts an optional `pipelines` array of up to 16 trusted
YAML strings, each at most 64 KiB. It applies them in ascending priority and
preserves request order for ties.

Default sizes are 10,000, 100,000 and 1,000,000 rows, with two query warmups and
seven recorded samples, plus three conversion warmups and 25 conversion samples.
Reports retain samples, median and nearest-rank p95 (the maximum with seven
samples), generated queries/settings, schema, package versions and source hashes.
Execution evidence belongs in ignored `local/`.

## Paired numeric measurements

Pass `--paired-baseline /path/to/prior/conversions.json` to qualify and measure
prior RSigma SQL, current generic RSigma SQL, current schema-specialized RSigma
SQL and pySigma ClickHouse SQL on the same numeric table at each size. Route
order rotates; every warmup and sample must match the oracle. Baseline SQL is
also checked against exact control identities before scaling. Reports retain
raw samples, SQL, settings, action/pipeline plans and SQL byte counts. The
baseline file is hashed in metadata. A mismatch aborts the paired run and the
service context removes its owned resources.

The specialized route supplies the observed `Value Int64` schema to the Rust
converter and guards it in the emitted SQL. It is reported separately from
generic conversion; it does not establish schema-free CLI performance. The
runner obtains this metadata through source qualification. Analyzer-only timing
and query-log counters are explicitly unavailable in this harness; response
statistics and client wall time are retained without subtracting unrelated clocks.

## Interpreting measurements

Both services receive the same logical JSON records and have two CPUs and
1,536 MiB memory each; Elasticsearch uses a 768 MiB heap. Antalya queries are
limited to two threads and 1 GiB query memory. Antalya reads a
MergeTree ordered by occurrence ID. Elasticsearch uses one shard, no replicas,
indexed keyword/numeric fields and a lowercase keyword multifield for ordinary
caseless predicates; original case remains in `_source` and raw fields. The
measurements include the cost of these physical access paths.

Query/request/condition caches are disabled; OS/page caches remain warm. Queries
run sequentially on a shared host, without CPU pinning or background-load
isolation. Low-cardinality repeated patterns compress well. Storage counters
retain their engine-specific meanings. The fixture does not establish cold-start
latency, concurrent throughput, production sizing, ingestion performance, or a
general speedup. Interpret per-case timings alongside result admission and
resource conditions. ES|QL fixed buckets are not sliding-window equivalence;
see the backend's [known limitations](https://github.com/SigmaHQ/pySigma-backend-elasticsearch#known-limitations).

## SQL nonregression decision

`qualify.py` compares two frozen `conversions.json` files on the same hot Antalya
table. Select the affected cases explicitly. It checks the ordinary queries'
eight-row identities before timing; when present, `count_query` supplies the timed
detection count. Correlations retain their complete group results. Every warmup
and measured query must match the independent oracle.

```sh
local/performance-venv/bin/python tests/performance/qualify.py \
  --baseline local/before/conversions.json \
  --candidate local/current/conversions.json \
  --cases numeric --output local/sql-nonregression
local/performance-venv/bin/python tests/performance/sql_analysis.py \
  --report local/sql-nonregression/report.json \
  --output local/sql-nonregression/reanalysis.json
```

The default is one million rows, two fresh service sessions, two warmups per
query, four before/before control blocks and eight before/current comparison
blocks per session. Blocks alternate ABBA and BAAB order. Each arm executes 100
queries; `--queries-per-arm` changes that fixed count for both variants. Each
arm must accumulate at least one second of request/JSON-decoding wall time.
The oracle checks and telemetry collection are outside that latency clock.
Observation intervals must follow the recorded order without overlap and may
exceed their accumulated query clocks by at most 10%.

The analyzer uses geometric paired ratios and deterministic 4,000-draw bootstrap
intervals, resampling blocks both with and without session grouping. A control
ratio must lie within 2% of one, with both 95% intervals and session ratios inside
5%. The comparison's upper interval bounds and each session ratio must be at
most 1.05. A failed or inconclusive comparison exits 2. These are per-case
decisions for the declared fixture, not production tail-latency estimates.

Linux cgroup v2 counters for the owned containers must be visible from the host.
The preflight requires every observed CPU at most 20% busy and CPU pressure at
most 10%. During each arm, the analyzer subtracts owned service and client CPU
from host activity. Remaining activity must be at most 5% of one core, I/O wait
and steal at most 1% each, and CPU pressure at most 10%. Throttling or memory
limit events invalidate the arm. Raw counters, individual timings, exact query
and input identities, plans and service configuration remain in the report.
Each query retains a canonical result digest. Reanalysis requires the matching
collector sources and dependency lock and verifies the frozen conversion inputs.
The harness never retries admission or drops contaminated samples.

Use `--diagnostic --rows 8 --sessions 1 --control-blocks 1
--comparison-blocks 1 --queries-per-arm 1` for a small functional check. It can
run on a busy host but always remains unqualified. A normal preflight refusal
starts no services. An interrupted service session retains its resource names
in `session-N/services.json` after readiness; this inventory is not available
for an interruption during startup. Remove only identified owned resources.

This decision covers generated-query request latency. It excludes conversion,
ingestion, full-runner orchestration, MV execution, recovery and alert publication.
Existing seven-sample reports lack the controls and telemetry needed for this
decision and cannot be promoted by reanalysis.
