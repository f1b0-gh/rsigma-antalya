# Experimental SQL performance probes

This laboratory tests performance opportunities without changing the production
RSigma converter. It separates predicate simplification, physical data design,
correlation reuse, execution settings, Iceberg reads and SQL/Rust execution.
The [production benchmark](../../tests/performance/README.md) remains the source
for general RSigma/pySigma comparison and backend admission rules. The maintained
converter probe selects `distinct_mode=exact` for exact oracle comparisons.
The matched storage comparison also reports **approx** separately; its small
cardinality fixture does not replace the
[estimator qualification](../../docs/optimizations.md#distinct-cardinality-policy).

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

The [current performance comparison](../../docs/performance.md) reports the
maintained converter and staged hot profiles, including inverted text indexes.
Per-opportunity records retain exact qualification, raw samples, plans and costs
under ignored `local/`. Failed or non-equivalent routes never receive a speed ratio.

The laboratory also retains integer/NULL/list qualification, Elastic admission,
Iceberg and combined-source probes. These have distinct source and output contracts;
their timings are not interchangeable with the hot comparison.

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
integrates qualified numeric/scalar simplification and index-visible substring
predicates separately, with schema guards and regression tests; see its [current limits and measurements](../../docs/performance.md).
Storage layout and persistent-state prototypes remain experimental.

## Staged hot promotion checks

`run_promotion.py` compares a baseline emitter with the current emitter and pinned
pySigma/Elasticsearch routes. It checks eight-event identities before timing;
unsupported conversions, incompatible outputs and unavailable engine routes stay
in the report and do not enter speed comparisons. Every recorded sample checks
its scaled oracle. Correlation controls retain complete bucket/group/count output.

```sh
local/performance-venv/bin/python experimental/sql-performance/run_promotion.py \
  --baseline /path/to/baseline-rsigma-performance \
  --rust /path/to/current-rsigma-performance \
  --sizes 0,10000,100000,1000000 --sessions 2 \
  --output local/hot-promotion
```

An optional `--scalar` emitter isolates normalization from subsequent predicate
changes. Reports retain emitter hashes, exact SQL/settings, Python sources,
service versions, rotating samples, query counters, part/merge topology and host load. Run without
concurrent builds. Timings include HTTP and decoding; preparation and index build
costs are separate.

The physical profiles compare occurrence ordering, source/time ordering,
projections and PREWHERE with original IDs/payloads. Text-index profiles compare
index off/on, native/generated predicates and Elasticsearch on identical rare
and common search data, with repeated and unique text values at the same selectivity. Their timing metric is count latency, with complete
ClickHouse identity admission outside timing. Shared scans instead return every
(rule, occurrence, original text, original payload) tuple, including overlaps.
These controlled schemas do not choose a production sort key or modify a host's
tables.

Preaggregation and append-once materialized views check complete counts and charge
preparation/insertion costs. Replay is tested against a source contract with
unique occurrence identities: a raw append-count view double-counts retries.
Separate late-insert and expiry controls check live updates and explicit read
windows. Previously published alerts still need an update policy, and retained
state needs a retention policy. These prototypes remain experimental; their
latency alone does not qualify generalized incremental Sigma correlation.

The staged harness's fixed 1,536 MiB service envelope activates automatic immediate
allocator purging on the pinned Antalya image. Treat its output as a constrained
memory profile, not a general engine ranking. The [performance comparison](../../docs/performance.md)
separates this profile from the 4 GiB follow-up and records the allocator diagnostic.

## Runner-generated Iceberg scans

`run_iceberg_runner.py` compares the actual SQL, settings and typed parameters
exported by two runner revisions on the same pinned Iceberg snapshot. It uses a
4 GiB / two-CPU Antalya container, local RustFS and the pinned REST catalogue.
It returns full detection rows or complete correlation results with contribution
evidence; the timer includes HTTP and JSON decoding. Preparation, Rust query
export, admission checks and result ordering are outside that timer. This is
query execution, not end-to-end runner throughput or a new Elasticsearch comparison.

Build the `iceberg_queries` test helper against each reviewed runner revision:

```sh
cargo test --locked --manifest-path rsigma-antalya-runner/Cargo.toml \
  --test iceberg_queries --no-run
```

Keep the two executable paths printed by Cargo as `BASELINE_EXPORTER` and
`CURRENT_EXPORTER`; copy them under `local/` before rebuilding the same target.
Use the same test helper in both workspaces when the baseline predates it.
The executables export queries only; they do not grant dispatch authority.

```sh
local/performance-venv/bin/python experimental/sql-performance/run_iceberg_runner.py \
  --baseline "$BASELINE_EXPORTER" --current "$CURRENT_EXPORTER" \
  --rows 1048576 --sessions 2 --samples 5 --output local/iceberg-runner
```

The output directory must be new. The campaign checks detection payloads,
correlation counts and complete contribution identities on cold-only and mixed
hot/cold inputs. It appends a conflicting row in a new Iceberg snapshot after
pinning, then verifies that the pinned results remain stable. After timing, a
conflicting hot duplicate must fail even when its payload does not match the rule.
A separate control disables pruning and must return the same complete result.

Read `ParquetReadRowGroups`, `ParquetPrunedRowGroups`, object-store bytes/requests
and file metadata counters together. The reader can report post-filter
`read_rows`, so identical row counts do not establish identical decoding work.
The pruning benchmark covers unpartitioned, append-only snapshots on a single
server using the existing source integrity checks.

The equality-delete regression runs the exported tumbling correlation and checks
the surviving occurrence on a real Iceberg v2 snapshot. It uses the same Docker
services and the Python 3.13 performance environment. Set `CURRENT_EXPORTER`
to the executable printed by the Cargo command above.

```sh
uv pip install --python local/performance-venv/bin/python pyarrow==20.0.0 pyiceberg==0.10.0
RSIGMA_ICEBERG_QUERY_EXPORTER="$CURRENT_EXPORTER" local/performance-venv/bin/python \
  -m unittest discover -s experimental/sql-performance -p test_iceberg_equality_delete.py
```

A separate untimed control writes four Parquet row groups **without timestamp
statistics**, verifies their footers, and compares old/current generated detection
queries with pruning enabled. It needs the optional `pyarrow==20.0.0` fixture
writer in the same Python environment:

```sh
local/performance-venv/bin/python -m pip install pyarrow==20.0.0
local/performance-venv/bin/python experimental/sql-performance/run_iceberg_missing_stats.py \
  --baseline "$BASELINE_EXPORTER" --current "$CURRENT_EXPORTER" \
  --output local/iceberg-missing-statistics
```

It checks full matching payloads and an empty window. All measured nonempty-file
scans must retain query-log evidence of either decoded or pruned row groups;
a query ID with no physical activity counters cannot qualify a campaign.

## Iceberg access paths and shared scans

These bounded experiments extend the generated-query fixture above. They require
its query exporter, Docker and the optional `pyarrow==20.0.0` writer. Each command
creates and cleans its own Antalya, RustFS and catalogue services. Run campaigns
sequentially, without concurrent builds, and use a new output directory each time.

```sh
local/performance-venv/bin/python experimental/sql-performance/run_iceberg_access.py \
  --exporter "$CURRENT_EXPORTER" --rows 262144 --samples 5 \
  --output local/iceberg-access
local/performance-venv/bin/python experimental/sql-performance/run_iceberg_pipeline.py \
  --exporter "$CURRENT_EXPORTER" --samples 5 \
  --output local/iceberg-pipeline
```

The access campaign compares contiguous ClickHouse-written files, contiguous and
interleaved PyArrow files, and a day partition rewrite. It decodes the actual Avro
manifest metrics by field ID, retains footer evidence, and checks complete event
payloads for selective, empty and broader windows. Controls disable partition/file
pruning, page filtering and Bloom filtering separately; additional controls vary
remote read buffers and seek thresholds. Native point-query witnesses deliberately
omit the runner's duplicate guard and are diagnostics only. Query-log counters
must cover every timed query, including empty results whose files are all pruned.

The pipeline campaign uses 65,536 events with a 256-byte payload, an 8,192-event
window and two generated detection rules. The hot fixture copies the same data to
MergeTree and substitutes only the physical source in the SQL; it is not a hot
source-manifest restoration test. It compares full payloads, two-stage retrieval,
separate/shared rule scans, and reused/fresh Python HTTP sessions. Every timed
result includes the complete requested rows and, for batches, the rule ID. The
candidate-first route deliberately bypasses source validation: a conflicting
nonmatching duplicate must expose that shortcut as unsafe. It is never a
production replacement. The shared scan is limited to flat detections with
byte-identical source prefixes and settings; generalized correlations, mixed
sources and authorization are outside its scope.

Timers include all HTTP stages and JSON decoding; preparation, Rust SQL export,
oracle validation and final ordering are excluded. The pooling comparison does
not benchmark `ureq` against `reqwest`: the production Arrow route already uses
pooled Hyper, with `reqwest` for control/catalogue calls. Results and promotion
limits are described in [the optimization inventory](../../iceberg-optim.md).

## Runner batch sizing

`run_detection_batch_scale.py` executes the same 64-rule catalog with different
group sizes, using the actual `PreparedDetectionBatch` SQL exported by the runner.
The individual reference executes all 64 rules sequentially. Each sample must return
the complete independent Python oracle, including original payloads, overlapping
matches and an empty member. The source has 65,536 events in four contiguous
PyArrow files. Profiles cover literal predicates in 512/8,192-event windows,
regular expressions in an 8,192-event window and dense overlapping results in a
512-event window.

```sh
local/performance-venv/bin/python experimental/sql-performance/run_detection_batch_scale.py \
  --exporter "$CURRENT_EXPORTER" --sizes 1 2 4 8 16 --samples 3 \
  --output local/iceberg-batch-a
```

Repeat in a fresh output directory for an independent service session. The
harness also accepts sizes 32 and 64. Its exporter explicitly sets `max_rules`
to each requested group size; the production default remains 16 and the supported
ceiling is 64. Retain the exporter hash and all generated queries. No generated
SQL is rewritten after export.

One warmup and rotating measured routes check full output on every execution.
Reports retain client wall latency, response bytes, SQL bytes, server duration,
read rows/bytes, query memory and Parquet/S3 counters for each measured query.
Preparation, query export, final sorting and oracle validation are outside the
timer. These are HTTP/JSON SQL measurements; the real Arrow lifecycle has separate
functional tests. Large result sets can exceed the runner's default 8 MiB attempt
budget even when SQL is faster. This campaign neither raises that budget nor
establishes end-to-end Rust/Arrow throughput or an Elasticsearch comparison.

## Producer, layout and metadata qualification

`run_producer_statistics.py` imports four files exported by the corrected
[ECSpect writer](../../patches/ecspect/README.md) without rewriting them. It
checks complete logical rows in narrow, boundary-crossing and broad windows,
retaining actual footers, Iceberg metrics and file-pruning counters.

`run_iceberg_p0.py` requires PyArrow 20.0.0 and a retained selective query from
`run_iceberg_access.py`. It rebinds that generated SQL to new owned snapshots.
The fixture contains skewed tenants, out-of-order arrivals and negative timestamps.
It compares arrival, time-first, tenant-first and hour-partitioned layouts with
complete payload oracles. Preparation time and file sizes remain separate from
query time. Each route uses one warmup and three rotating measured samples;
repeat in a fresh session before interpreting small latency differences.

```sh
python experimental/sql-performance/run_producer_statistics.py \
  --files local/producer-files --output local/producer-statistics
python experimental/sql-performance/run_iceberg_p0.py \
  --template local/iceberg-access/clickhouse/queries.json \
  --output local/iceberg-p0-a --rows 16384
```

The metadata experiment compares default freshness against a five-second engine
TTL, then tests old/new/old pinned snapshots and removal of an owned catalogue
entry. TTL never replaces runner authorization or retention validation. An engine
that still reads a removed entry is not qualified for a default TTL change.
No production catalogue is modified.

The manifest diagnostic classifies actual Avro summaries and independently checks
any exclusions against full file metrics. The [C++ predicate](../iceberg-manifest-pruning/README.md)
is not installed in the engine, so reference exclusions are not measured avoided
reads. Partition evolution, delete application, production ingestion throughput
and multi-tenant authorization remain outside this fixture's qualification.
See [current findings](../../iceberg-optim.md#maintained-paths-and-experiments) for admitted scope.

### Producer clustering and explicit metadata reads

`run_iceberg_read_pin.py` compares actual Rust arrival-order/clustered files and
the ordinary catalogue/explicit metadata routes. It uses the same pinned engine
and complete three-field native fixture rows. First apply the two ECSpect patches
and export `native_parquet_clustering` with `ECSPECT_CLUSTER_OUTPUT` as documented
[in the producer patch](../../patches/ecspect/README.md#explicit-clustering).
Build the runner's `read_pin` test target; pass its executable to `--exporter`.
The script runs the explicitly ignored pin-export test itself.

```sh
python3 experimental/sql-performance/run_iceberg_read_pin.py \
  --files local/clustered-files \
  --exporter /path/to/owned-target/debug/deps/read_pin-HASH \
  --output local/read-pin-run
```

The laboratory verifies exact rows, schema/physical identity, per-query catalogue
requests and physical read counts. Timings include one fresh host REST GET,
schema/physical metadata lookup and SELECT; provisioning, LO admission and
completion receipts are separate. It also checks old/new/old snapshots, catalogue
removal, the explicit `MODIFY_SETTING`/schema-copy refusals, and physical table
replacement. It also checks concurrent independent generated pins, surviving
reads after peer removal, and source-object hashes across owned `DROP SYNC`.
It never changes production resources.
See the [host contract](../../docs/iceberg-read-pin.md) before using this route;
removing engine catalogue lookups is not permission to cache authority.

### Matched hot, Iceberg and Elasticsearch comparison

`run_storage_comparison.py` uses the standard eight-pattern fixture on all three
storage paths. It checks complete eight-event rows and detection identities, then
times detection counts and complete bucket/group/count correlations on one million
events. Exact and approx distinct have separate admission contracts; pySigma
ES|QL is admitted only to the approximate distinct comparison. Its small per-group
cardinality does not qualify estimator error bounds.

Use Python 3.13+, `tests/performance/requirements.txt`, PyArrow 20.0.0 and a release
build of `tests/performance`. Finish compilation before timing:

```sh
CARGO_TARGET_DIR="$PWD/local/comparison-target" \
  cargo build --release --locked --manifest-path tests/performance/Cargo.toml
python experimental/sql-performance/run_storage_comparison.py \
  --binary "$PWD/local/comparison-target/release/rsigma-performance" \
  --layout time256k \
  --output "$PWD/local/storage-comparison"
```

RSigma generates a scalar detection count for hot, pinned Iceberg and catalogue
reads. The report records both this query and the ordinary query used for the
identity check. Add `--no-direct-count` to compare with the earlier profile
that wrapped the generated row query.

Two fresh sequential sessions give Antalya and Elasticsearch 4 GiB and two CPUs
each. Elasticsearch uses a 2 GiB heap; Antalya uses two query threads and a 1 GiB
query limit. Local S3 (512 MiB) and the REST catalogue (384 MiB) are additional
Iceberg resources. The selected `time256k` profile uses four timestamp/ID-ordered
flat Parquet files and four row groups; every query covers the full dataset.
The original sixteen-file, 128-group profile remains the `baseline` default when
`--layout` is omitted. The hot table is copied from Iceberg with
identical column types, ordered by ID and consolidated into one part. Elasticsearch
uses the standard keyword/caseless mapping, one shard and one merged segment.
Ingestion, consolidation, source checks and conversion are outside query clocks.

Two warmups precede seven rotating samples per route. Recorded time covers query
HTTP/JSON decoding, including any engine catalogue/metadata reads. The pin route
uses an explicit metadata JSON binding and snapshot; the REST-catalogue route
uses that same snapshot. This benchmark does not execute the runner's host-side
read-pin authority checks, triage or delivery. It does not measure selective time
pruning, cold-cache object storage or remote-cloud latency.

Every timed output must match the fixture oracle. Manifest inventory, timestamp
bounds/null counts, input hashes, physical query counters, source dependencies,
service versions, preparation/storage costs and cleanup receipts remain in the
output directory. Query/result caches are disabled; warm metadata and OS caches
are allowed. Unsupported output contracts remain explicit refusals. Use
`--rows 8192 --sessions 1 --warmups 1 --samples 1` for live smoke qualification.
The fixture deletes local Parquet after upload and removes its owned services and
object-store volumes on exit. Remove the owned build target after qualification.

### Iceberg layout, reader and cache qualification

`run_iceberg_tuning.py` screens bounded file counts, row-group/page sizes,
compression, dictionary encoding and timestamp ordering against the same logical
million-event fixture. It then tests supported reader settings and an optional
256 MiB filesystem cache. Detection counts use the same generated scalar profile
as the matched comparison. Pass `--no-direct-count` for reader or layout
comparisons against earlier wrapped-row runs. Existing metadata caches stay enabled. Obsolete,
missing and already-default settings are recorded separately from candidates.

```sh
python experimental/sql-performance/run_iceberg_tuning.py \
  --binary "$RSIGMA_PROBE" --output "$PWD/local/iceberg-screen" --readers --cache
```

Screening uses two warmups and three rotating measured samples. Its adaptive
winner is only a candidate. Freeze a layout and any reader options before a
fresh two-session comparison against `baseline`, using `--layouts baseline NAME
--finalist NAME --reader-setting NAME=VALUE --sessions 2 --samples 7`. Omit the
reader option when defaults win. `--rows 8192 --samples 1 --warmups 1` is a
functional smoke check, not performance evidence.

Full detection IDs qualify every reader/cache condition outside timing;
every warmup and sample checks detection counts or complete correlation tuples.
Reports retain the exact executed wrapper and its plans, query IDs, source
hashes/metrics, effective settings, preparation costs and physical counters.
Native timestamp controls check all matching IDs and an empty window. Cache
reports require source fills on cold reads, cache hits on warm reads, and no
cache-buffer activity with caching off. Cold samples reset the filesystem cache;
they do not flush the OS or metadata caches. Old/new/old snapshot controls check
an append while retaining the original metadata binding. This does not qualify
deletion, schema evolution or authorization/retention changes.

Add `--selective` for an ID-equality page/offset-index diagnostic on each layout.
Files record actual column/offset-index presence. Add `--bloom` for a separate
Antalya-written fixture: an invertible permutation spreads even keys across
groups, with one present key and one absent odd key inside the bounds. Compare
files written without Bloom filters, filters written with reader pruning off,
and filters written with pruning on. Footers verify actual Bloom bytes. Numeric,
explicitly typed numeric and fixed-width string keys also compare Iceberg with
direct Parquet reads; page filtering is disabled throughout. Present/absent
cases check exact identities. This reader diagnostic has different data
and handwritten SQL, so its timings do not enter the Sigma/Elasticsearch table.

The final matched storage comparator accepts the same `--layout NAME` and
repeatable `--reader-setting NAME=VALUE`. Reader options apply only to Iceberg;
Elasticsearch always ingests canonical ID order in fixed 2,000-event batches.
Filesystem caching remains disabled in the headline comparison. Rebuild all
storage paths in fresh sessions before updating its single README table.
Changing this flat PyArrow fixture does not change the deployed ECSpect writer
or justify a universal file-size/default-reader recommendation.

### Combined optimizations and concurrent rule execution

`run_iceberg_combined.py` combines native timestamp bounds, explicit file metrics,
clustered layout, groups of 16 detections and verified metadata read bindings.
The fixed catalog has 64 rules: overlapping and empty matches, substring and
regex predicates, and four dense predicates. Every execution must return the
same complete `(rule, original row)` multiset, including original payloads.

The default fixture contains 1,048,576 events, two tenants (7:1), fractional
microsecond timestamps and 16 files. Interleaved and clustered layouts contain
identical logical rows. PyArrow 20 produces flat columns with checked zero null
counts and timestamp bounds; this does not benchmark the nested ECSpect writer.
One window reads 8,192 events before tenant filtering; another crosses a clustered
file boundary. Tenant exclusion, overlap and empty-rule behavior are oracle gated.
That boundary bisects occupied microseconds: truncating timestamps to whole
seconds changes the expected result. The interleaved layout also groups tenant
and equality values by file through the ID modulo; this is a complete layout
comparison, not an isolated timestamp-sort effect.

Build the unchanged runner test targets `iceberg_queries` and `read_pin` in an
owned target directory. Use Python 3.13+, the pinned performance requirements and
PyArrow 20.0.0. Preparation and Rust compilation must finish before timing.

```sh
python experimental/sql-performance/run_iceberg_combined.py \
  --exporter /path/to/owned-target/debug/deps/iceberg_queries-HASH \
  --pin-exporter /path/to/owned-target/debug/deps/read_pin-HASH \
  --sessions 2 --samples 5 --output local/iceberg-combined
```

The six routes isolate layout, batching, read binding and then concurrency of
1/2/4 requests. Each request includes a fresh host catalogue read, a schema or
physical-source check, SELECT HTTP/JSON decoding and rule dispatch. Each worker
owns its HTTP session. Exported SQL targets the admitted relation directly;
the harness never rewrites an approved query. Runner query resource caps remain
unchanged. Results retain whole-catalog time, per-request service and queue times,
payload bytes, query counters, raw samples, source hashes and host CPU pressure.
Guard limits match the runner: one thread, 64 MiB, one second and 65 rows, with
snapshot settings preserved. Guard and SELECT counters are reported separately;
read bytes are logical bytes, memory is a per-query peak, and response bytes cover
decoded SELECT JSON only. All 16 files and exact timestamp/null metrics, physical
column inventory and every rule's membership are checked before timing.

Two fresh sequential service sessions use two warmups and five rotating samples
per route. Reported p95 values are observed sample statistics, not production tail
estimates. Queue time includes preceding requests from the same submitted catalog;
server times can overlap and must not be summed as wall time. This is a bounded
SQL workload on one local Antalya server and local S3. It excludes Rust Arrow
admission/completion, correlation workloads, triage, alert-envelope serialization
and delivery to PostgreSQL or Elasticsearch. It establishes no Elasticsearch
ranking. A 16,384-row mode is available for live functional qualification.

Local Parquet files are deleted after upload; owned services and object-store
volumes are removed by the fixture contexts. Keep compact reports and remove the
owned build target after qualification.

## Shared fixed-window correlation scans

`ClickHouseBackend::compile_shared_tumbling` is an explicit experimental planner
for 2–16 aggregate-only correlations over one detection. Members share a source,
fixed evaluation cutoff, tumbling window and native String grouping fields.
Supported metrics are event counts and distinct counts over the same qualified,
non-null integer/Bool column, with an exact or approximate policy per member.
The SQL reads the detection once and emits each member's key, bucket, groups and
metric after applying its own threshold. Buckets with no matching events produce
no output.

The caller must qualify schema, source authority and snapshot, forward every
returned setting, and retain the member mapping and estimation warnings. A query
failure invalidates the whole batch. The planner accepts already transformed
rules and a fresh backend; the JSON bridge refuses unapplied Sigma filter
documents. It does not apply pipelines or combine existing SQL
strings. It refuses runtime/custom attributes, aliases, JSON-backed data,
sliding/session windows, chains and contribution/evidence outputs. Collection
conversion and the runner do not select this path automatically.

The bridge uses correlation titles as unique member keys and accepts `exact` or
`approx` for each mode. The low-level upstream cardinality enum retains its
legacy `Hll`/`hll` spelling; this means the approximate policy.

```sh
cargo build --locked --manifest-path tests/performance/Cargo.toml --bins --examples
local/performance-venv/bin/python experimental/sql-performance/run_shared_correlations.py \
  --binary tests/performance/target/debug/rsigma-performance \
  --shared-binary tests/performance/target/debug/examples/shared_correlations \
  --output local/shared-correlations-a
```

Use the pinned performance Python environment plus PyArrow 20.0.0. Adjust binary
paths when using `CARGO_TARGET_DIR`. Compilation is outside the measured interval,
so Rust build optimization does not affect these SQL execution measurements.
Run a second fresh output directory to confirm a result. The harness uses the
million-event `time256k` fixture on pinned Antalya, compares three queries executed serially
with the shared query on Iceberg and hot MergeTree, and checks every complete
per-member aggregate tuple. Two warmups and seven alternating samples include
HTTP, decoding and member dispatch. Reports retain plans, query counters, snapshot
controls, binary/source hashes and host pressure; owned services are cleaned.
These results do not measure finding payloads, triage or delivery, and establish
no new Elasticsearch comparison.


### Runner correlations with complete evidence

The ignored `complete_runner_shared_scan_benchmark` test compares individual
execution with automatic catalogue planning on one million canonical events in
four Parquet files. One event in 32 matches; groups retain at most 32 complete
contributions. Every iteration verifies all member identities, metrics and
contribution manifests against the generated input oracle, on Iceberg and hot
MergeTree; the default two-variant mode also compares the individual result.

Build the test first and set `CORRELATION_TEST` to the executable path printed by
Cargo (adjust for `CARGO_TARGET_DIR`). From the repository root:

```sh
cargo test --locked --release --manifest-path rsigma-antalya-runner/Cargo.toml \
  --test correlation_batch_live --no-run
RSIGMA_CORRELATION_BENCH_ROWS=1000000 \
python3 ../antalya-rs/scripts/fixture.py \
  python3 experimental/sql-performance/runner_fixture_4g.py \
  python3 rsigma-antalya-runner/scripts/iceberg_fixture.py \
  python3 experimental/sql-performance/capture_runner_correlations.py \
  --build-profile release --binary "$CORRELATION_TEST" \
  --output local/runner-correlations-a
```

Repeat in a fresh output directory. The clock includes draft preparation,
source/catalogue admission, Arrow transfer, remote completion verification,
occurrence decoding and complete evidence encoding/validation. Separate phase
timers distinguish response transfer from identity-bound terminal proof, as well
as the other costs. Reports record the actual query-log publication interval and
control-query timestamps; response EOF alone never counts as completion.
Independent input-oracle checks have their own timer
outside the run clock, alongside final cross-run sorting/equality. The clock also
excludes fixture/deployment creation, durable publication and downstream delivery.
Build provenance checks that the binary actually disables debug assertions. SQL is
executed with its actual Arrow projection and without a benchmark-only sort.
Two warmups precede three alternating measured samples per route, repeated on
fresh services. Reports retain actual SQL,
capture-time workspace hashes, binary hashes/build flags, query counters and host
load. Workspace hashes do not prove which sources produced a supplied binary;
retain an immutable build-time source/binary manifest for before/after comparisons. The owned wrapper restarts the
pinned bearer fixture at **4 GiB / two CPUs** with the normal server memory policy;
query and output budgets remain unchanged (512 MiB per query), with an absolute
256 MiB external-aggregation threshold. For a pre-budget baseline, apply the same
threshold to the owned fixture user for both binaries and record that profile;
otherwise a failed baseline is a memory refusal, not a latency sample. Set
`RSIGMA_CORRELATION_BENCH_VARIANTS=shared` to qualify only the shared path against
the same independent oracle. Keep compilation outside the measurement window.
These full-runner results are distinct from aggregate-only SQL comparisons and
imply no new Elasticsearch ranking. Owned fixture services are removed on exit.

Inside the same live fixture, `probe_runner_spills.py --report <runner.json>
--output <fresh-directory>` tests query-scoped spill thresholds with one and two
simultaneous queries. It retains the exported SQL and 512 MiB cap, verifies complete
metrics and contributions, and records memory refusals separately. This diagnostic
uses HTTP/JSON and does not measure source admission or Arrow completion.

For the query-log visibility diagnostic, change only the owned fixture's
`query_log.flush_interval_milliseconds` from 7500 to 1000, restart that container,
and rerun the same release binary against its retained snapshot/hot table. Capture
both effective intervals and compare complete semantic digests. This preserves
terminal proof but increases logging frequency; it is not a production default.
Do not substitute response EOF for remote success or mix these timings with the
ordinary publication-interval series.
