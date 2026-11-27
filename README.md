# RSigma for Antalya

Execute Sigma detection and correlation rules as SQL on
[Altinity Antalya](https://docs.altinity.com/altinityantalya/), over MergeTree data
or explicit Iceberg snapshots. This project adds the ClickHouse backend, data
contracts and execution adapter to [upstream RSigma](https://github.com/timescale/rsigma).

We keep only our integration code and patches here. Upstream is pinned and
reconstructed under ignored `local/`, so we can follow its development and propose
generic improvements upstream. See the [upstream workflow](docs/upstream.md).

## Run

Requires Git, Python 3.10+, Jujutsu and rustup; the Rust toolchain is pinned.

```sh
jj git clone https://github.com/f1b0-gh/rsigma-antalya.git
cd rsigma-antalya
python3 scripts/upstream.py prepare
cargo run --locked --manifest-path local/upstream/rsigma/Cargo.toml -p rsigma -- \
  backend convert /path/to/rules -t clickhouse
```

This generates SQL. For execution against Antalya, follow the
[runner setup](rsigma-antalya-runner/README.md), including its pinned dependencies
and Iceberg snapshot configuration. [Data contracts](rsigma-data/README.md) map
events and check rule compatibility before execution.

To run the SQL correctness matrix locally (Docker required):

```sh
cargo run --locked --manifest-path tests/sigma-execution/Cargo.toml -- \
  --engine --output local/sigma-execution-run
```

The output directory must be new. See [test details](tests/sigma-execution/README.md).

The [execution contract](docs/execution-contract.md),
[completeness audit](docs/completeness.md) and [qualification limits](docs/known-issues.md)
define source coverage, replay and publication guarantees.

## Results and limits

- Detection predicates, nested events, count/numeric/temporal correlations,
  sliding/tumbling/session windows and supported correlation chains execute in SQL.
- Distinct counts use hybrid HyperLogLog by default; `distinct_mode=exact` selects
  exact cardinality. [Guarantees and measured impact](docs/optimizations.md#distinct-cardinality-policy).
- Correctness matrix (exact mode): **2,302 executable SQL profiles and 2 expected refusals** across
  **1,180 fixtures**, plus targeted recursive-array, clock, source-state and replay regressions.
  Real HTTP and Iceberg fixtures verify retained sources, alert identities and
  evidence. The SQL/daemon comparison retains six explicit periodic coverage gaps.
- Support is still incomplete: raw flat/native JSON keywords, other runtime attributes,
  incremental state and arbitrary late arrivals retain restrictions. Per-trigger
  correlation output supports suppression/reset, per-group retention, original-event
  display and microsecond clocks. See the
  [support matrix](docs/rule-support.md) and [backend reference](docs/clickhouse.md).

## Performance summary

**Hot MergeTree, 1 million events, 4 GiB and 2 CPUs per engine.** Client median
milliseconds (HTTP and decoding included), two fresh sessions A / B; RSigma uses
qualified scalar columns without a text index. Detection returns counts;
correlations return complete bucket/group/count results.

| Workload | RSigma | pySigma → ES\|QL | pySigma → Lucene |
|---|---:|---:|---:|
| Substring detection | 45.83 / 50.61 | 70.82 / 62.62 | 29.97 / 25.99 |
| Event count | 121.21 / 384.23 | 134.94 / 333.05 | — |
| Distinct count | 198.66 / 137.13 (exact) | 215.44 / 129.24 (HLL++) | — |

All displayed routes match the fixture oracle; ES\|QL distinct is approximate
in general. Shared-host variation reverses some rankings, so these results do
not establish a universal winner. Distinct uses a separate measurement cohort.

In a separate **server-time** probe with 1 million unique values, HLL reduces
**241 → 163 ms** and query memory **48.55 → 4.26 MB**, with **0.1148% observed
error**. At 2,500 distinct values per group it takes 136 ms versus 125 ms exact:
the gain is not universal, and observed error is not a guaranteed bound.

A separate **Iceberg** comparison executes full runner-generated results on
1,048,576 events. Native time bounds reduce selective detection from
**422 / 384 ms to 181 / 165 ms** across two sessions, decoding **1 instead of
116 Parquet row groups**. This is a before/after comparison on pinned snapshots;
it does not compare Iceberg with Elasticsearch or measure end-to-end runner throughput.
See [methodology and full comparisons](docs/performance.md) and
[optimizations, eligibility and exact confirmation](docs/optimizations.md).
Shared scans are maintained for compatible detections: 16 rules by default,
up to 64 explicitly. On a separate **1,048,576-event Iceberg fixture**, 64 mixed
detection rules return **62,651 full-payload matches** in **3.31 / 1.55 s** with
clustered files, read pins and four concurrent batches of 16, versus
**36.07 / 25.94 s** individually on interleaved files. These two-session medians
include source checks and SQL HTTP/JSON execution, not the full runner/SIEM
pipeline. See the [combined benchmark and limits](iceberg-optim.md#combined-million-event-catalog)
and [batch sizing](iceberg-optim.md#runner-batch-sizing).
Physical layouts and incremental state remain
[experimental](experimental/sql-performance/README.md).

MIT — [LICENSE](LICENSE). Regular code updates; no packaged releases.
