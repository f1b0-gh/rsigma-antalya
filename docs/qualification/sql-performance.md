# Experimental SQL performance probes

> **Historical procedure.** These commands use the [qualification sources at
> `7ff0200b`](https://github.com/f1b0-gh/rsigma-antalya/tree/7ff0200b83593edd6926971161668bc70a2296e8/experimental/sql-performance). Run them in a separate
> checkout of that revision using its dependency and setup instructions.
> The current distribution omits this harness.

Run these commands from the repository root on Linux with Docker. Prepare the
patched upstream checkout and the pinned CPython 3.13 performance environment
as described in the benchmark setup. Activate that environment for all Python
commands below. Use a fresh output path for each run, finish builds before
timing and run campaigns sequentially. Reports retain the parameters, SQL,
oracle results and available counters. [Benchmark setup](performance.md#run) · [Measured results](../performance.md)

## Run

Build the release converter and set its absolute path once. The PyArrow wheel
is needed for the flat Iceberg file fixtures.

```sh
. local/performance-venv/bin/activate
uv pip install --python "$VIRTUAL_ENV/bin/python" pyarrow==20.0.0
export CARGO_TARGET_DIR="$PWD/local/performance-target"
cargo build --release --locked --manifest-path tests/performance/Cargo.toml
export RSIGMA_PROBE="$CARGO_TARGET_DIR/release/rsigma-performance"
python -m unittest discover -s experimental/sql-performance -p 'test_*.py'
```

## Matched hot, Iceberg and Elasticsearch comparison

To reproduce the local million-event campaign, select the four-file
`time256k` profile explicitly. Without `--layout` the harness uses a
16-file baseline. The command provisions the services and checks the counts,
complete bucket/group/count tuples, and eight-event admission controls against
the same logical fixture on every route.

```sh
python experimental/sql-performance/run_storage_comparison.py \
  --binary "$RSIGMA_PROBE" --layout time256k \
  --output local/storage-comparison
```

Defaults are two fresh sessions, two warmups and seven rotating samples per
admitted route. Add `--rows 8192 --sessions 1 --warmups 1 --samples 1` for
a smoke test. Exact and approximate distinct have separate admission policies.
The scalar substring count and the control query for complete matching IDs
appear separately in the report. `--no-direct-count` measures a count around
the generated row query. [Local fixture, versions and timing contract](../performance.md#matched-hot-iceberg-and-elasticsearch)

## Coverage

The numbered probes cover these workloads.

| IDs | Scope |
|---|---|
| 1–10 | Numeric and text predicates, mixed lists, negation, common expressions and optimizer settings on qualified Hot MergeTree fixtures. |
| 11–24 | Extracted columns, presence states, sort keys, payload retrieval, projections, PREWHERE, Bloom/text indexes, regex prefilters and multi-search. |
| 25–33 | Shared scans, fixed windows, reused child/aggregate state, deferred evidence, immutable buckets and append-once counts. Two aggregate witnesses (29 and 31) only check aggregate outputs. |
| 34–39 | Threads, blocks, JIT, caches, transport and a process-local compilation cache. |
| 40–42 | Local-S3 Iceberg, mixed hot/cold overlap and an SQL prefilter with a Rust residual. The residual fixture evaluates one Int64 predicate. |

```sh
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

Combine the two-session reports with the summarizer.

```sh
python experimental/sql-performance/summarize.py --logical local/sql-logical \
  --physical local/sql-physical --host local/sql-host --iceberg local/sql-iceberg \
  --output local/sql-results
```

## Staged hot promotion checks

Use an optimized converter built from the baseline revision as `RSIGMA_BASELINE`.
The audit records per-query profiles and physical access. The promotion harness
checks identity controls then compares oracle-approved hot routes on its
1.5 GiB engine configuration. The optional `--scalar` binary isolates scalar
normalization. Setup and index mutation are outside query time.

```sh
python experimental/sql-performance/audit_hot.py \
  --baseline "$RSIGMA_BASELINE" --rust "$RSIGMA_PROBE" \
  --output local/hot-audit
```

```sh
python experimental/sql-performance/run_promotion.py \
  --baseline "$RSIGMA_BASELINE" --rust "$RSIGMA_PROBE" \
  --sizes 0,10000,100000,1000000 --sessions 2 --output local/hot-promotion
```

## Runner-generated Iceberg scans

Restore the runner's pinned Antalya dependency before building runner test
targets. To compare revisions, build the query exporter in each checkout and
save the executable path Cargo prints. Set `BASELINE_EXPORTER` and
`CURRENT_EXPORTER` to those two files. The exporter only produces SQL,
settings and parameters. [Runner setup](https://github.com/f1b0-gh/rsigma-antalya/blob/7ff0200b83593edd6926971161668bc70a2296e8/docs/runner.md#setup)

```sh
cargo test --locked --manifest-path rsigma-antalya-runner/Cargo.toml \
  --test iceberg_queries --no-run
```

```sh
local/performance-venv/bin/python experimental/sql-performance/run_iceberg_runner.py \
  --baseline "$BASELINE_EXPORTER" --current "$CURRENT_EXPORTER" \
  --rows 1048576 --sessions 2 --samples 5 --output local/iceberg-runner
```

The harness checks detection payloads and complete correlation contributions on
cold and overlapping hot/cold sources, stability after an append, conflicting hot
duplicates and pruning-disabled output. The timer covers HTTP/JSON. For physical
reads compare Parquet groups and S3 bytes/requests alongside `read_rows`.
The missing-statistics control verifies the written footers and both a matching
and an empty window.

```sh
python experimental/sql-performance/run_iceberg_missing_stats.py \
  --baseline "$BASELINE_EXPORTER" --current "$CURRENT_EXPORTER" \
  --output local/iceberg-missing-statistics
```

The opt-in equality-delete regression requires PyIceberg and the current
exporter. It verifies the surviving occurrence in a real v2 snapshot.

```sh
uv pip install --python local/performance-venv/bin/python pyarrow==20.0.0 pyiceberg==0.10.0
RSIGMA_ICEBERG_QUERY_EXPORTER="$CURRENT_EXPORTER" local/performance-venv/bin/python \
  -m unittest discover -s experimental/sql-performance -p test_iceberg_equality_delete.py
```

## Iceberg access paths and shared scans

The access campaign inspects file bounds/null counts by field ID and compares
clustering, a day-partition rewrite and reader settings on full payloads.
The pipeline fixture compares shared scans, two-stage retrieval and HTTP session
reuse on a 65,536-event source. A conflicting nonmatching duplicate must expose
the unsafe candidate-first shortcut. Setup, final ordering and oracle checks
are outside the clocks.

```sh
local/performance-venv/bin/python experimental/sql-performance/run_iceberg_access.py \
  --exporter "$CURRENT_EXPORTER" --rows 262144 --samples 5 \
  --output local/iceberg-access
local/performance-venv/bin/python experimental/sql-performance/run_iceberg_pipeline.py \
  --exporter "$CURRENT_EXPORTER" --samples 5 \
  --output local/iceberg-pipeline
```

## Runner batch sizing

The 64-rule catalogue checks complete rule/event rows against an independent
oracle, including overlaps, dense output and an empty rule. The individual
reference runs sequentially. Run once per fresh session to compare results.

```sh
python experimental/sql-performance/run_detection_batch_scale.py \
  --exporter "$CURRENT_EXPORTER" --sizes 1 2 4 8 16 32 64 --samples 3 \
  --output local/iceberg-batch-a
```

The generated SQL uses `PreparedDetectionBatch` with an explicit maximum for
each group. HTTP/JSON bytes and times cover SQL execution. Real Arrow result
budgets are enforced separately. [Sizing results](../iceberg-optim.md#runner-batch-sizing)

## Producer, layout and metadata qualification

`run_producer_statistics.py` imports four exported Rust/ECSpect files
without rewriting. `run_iceberg_p0.py` requires a selective SQL template from
`run_iceberg_access.py`. It probes negative timestamps, layout, catalogue
freshness, snapshot retention and actual Avro manifest summaries.
For both ECSpect exports, set `ECSPECT_TEST_RUN` to an existing scratch directory.
Generate the input with the ECSpect SDK’s `native_parquet_statistics` test. Enable
`analytics` and run the ignored `export_statistics_fixture` case with
`ECSPECT_STATS_OUTPUT` set to a fresh directory. Pass that directory as `--files`.

```sh
python experimental/sql-performance/run_producer_statistics.py \
  --files local/producer-files --output local/producer-statistics
python experimental/sql-performance/run_iceberg_p0.py \
  --template local/iceberg-access/clickhouse/queries.json \
  --output local/iceberg-p0-a --rows 16384
```

### Producer clustering and explicit metadata reads

In the ECSpect SDK, run the `native_parquet_clustering` test with `analytics`
enabled and `ECSPECT_CLUSTER_OUTPUT` set to a fresh directory. Pass that directory
as `--files`. Build the runner's `read_pin` test and set `PIN_EXPORTER` to the
executable Cargo prints. The
fixture checks original rows and old/new/old snapshots, fresh host authority,
binding replacement, peer removal and source-object hashes. The clock includes
a fresh catalogue read, physical/schema lookup and SELECT. [Read-pin contract](../iceberg-read-pin.md)

```sh
cargo test --locked --manifest-path rsigma-antalya-runner/Cargo.toml --test read_pin --no-run
python experimental/sql-performance/run_iceberg_read_pin.py \
  --files local/clustered-files --exporter "$PIN_EXPORTER" --output local/read-pin-run
```

### Iceberg layout, reader and cache qualification

`run_iceberg_tuning.py` varies file/group/page sizes, encoding, clustering,
reader settings and an optional 256 MiB filesystem cache. It checks full IDs
outside the query timer, all timed counts/bucket tuples, cache fills/hits,
and old/new/old snapshots. Specify `--selective --bloom` to inspect page/offset
indexes and the separate native-writer Bloom control.

```sh
python experimental/sql-performance/run_iceberg_tuning.py \
  --binary "$RSIGMA_PROBE" --output "$PWD/local/iceberg-screen" --readers --cache
```

For confirmation, fix the selected layout with `--layouts baseline time256k
--finalist time256k --sessions 2 --samples 7`. Use `--no-direct-count` for
the published wrapped-row layout comparison. [Layout results](../iceberg-optim.md#qualified-broad-scan-layout)

### Combined optimizations and concurrent rule execution

This 64-detection catalogue uses 16 files and 1,048,576 events on two tenants.
It compares interleaved and clustered layouts, individual and grouped scans,
direct bindings and concurrency 1/2/4 with fresh host checks. Both windows
check the full multiset of rule/row matches. The clock includes queueing,
checks, HTTP/JSON and rule dispatch. Use `--rows 16384` for a functional run.

```sh
python experimental/sql-performance/run_iceberg_combined.py \
  --exporter "$CURRENT_EXPORTER" --pin-exporter "$PIN_EXPORTER" \
  --sessions 2 --samples 5 --output local/iceberg-combined
```

## Shared fixed-window correlation scans

The experimental `ClickHouseBackend::compile_shared_tumbling` bridge accepts
2–16 aggregate-only correlations sharing a detection, cutoff, tumbling window
and native String grouping fields. Members count events or distinct values of
one qualified non-null integer/Bool column. It accepts thresholds and
exact/approximate policies per member. The caller owns schema, authority,
settings and member mapping. Runtime controls, chains, sliding/session windows
and contribution outputs are refused. The automatic runner planner has a
separate complete-evidence contract.

```sh
cargo build --locked --manifest-path tests/performance/Cargo.toml --bins --examples
python experimental/sql-performance/run_shared_correlations.py \
  --binary "$CARGO_TARGET_DIR/debug/rsigma-performance" \
  --shared-binary "$CARGO_TARGET_DIR/debug/examples/shared_correlations" \
  --output local/shared-correlations-a
```

### Runner correlations with complete evidence

The opt-in `complete_runner_shared_scan_benchmark` test checks individual and
shared plans against an independent input oracle. It uses one million events in
four Parquet files, three correlation rules and both hot and Iceberg sources.
Build first, then set `CORRELATION_TEST` to the release executable path Cargo
prints. The bearer and Iceberg fixture wrappers require the pinned Antalya
sibling and the runner's Python fixture dependencies. [Runner setup](https://github.com/f1b0-gh/rsigma-antalya/blob/7ff0200b83593edd6926971161668bc70a2296e8/docs/runner.md#setup)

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

Each measured request includes preparation, authorization, Arrow transfer,
terminal proof, decoding and encoding of complete evidence. The independent
oracle, cross-run equality, fixture provisioning and downstream writes are
outside that interval. Two warmups precede three alternating samples per route.
Repeat in a fresh service session and output path. The collector checks release
flags and records query IDs, server counters and the query-log publication
interval. Retain a build-time source/binary manifest when comparing revisions.

For shared-only runs use `RSIGMA_CORRELATION_BENCH_VARIANTS=shared`. The
`probe_runner_spills.py` diagnostic accepts `--report` and a fresh `--output`
inside an active fixture. It measures HTTP/JSON at varying spill thresholds.
The separate protected-snapshot identity test measures through confirmed
findings and attached evidence. [Protected-snapshot test command](../iceberg-read-pin.md#qualification)
