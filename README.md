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

The [execution contract](docs/execution-contract.md) defines occurrence identity,
window clocks, replay policies and acknowledgement boundaries.
The [completeness audit](docs/completeness.md) records each source occurrence's
stage outcomes and verified replay selections; [open issues](docs/known-issues.md)
retain observed failures and qualification limits.
For a real streaming-versus-SQL interface campaign, see the
[pipeline comparison](tests/pipeline-comparison/README.md). The separate
[Promise recovery experiment](experimental/promise-recovery/README.md) tests
checkpoint gaps, durable replay and duplicate alert delivery.

## Results and limits

- Detection predicates, nested events, count/numeric/temporal correlations,
  sliding/tumbling/session windows and supported correlation chains execute in SQL.
- Local validation: **2,302 SQL executions and 2 expected refusals** across
  **1,180 fixtures**, plus targeted recursive-array, clock, source-state and replay regressions.
  Real HTTP and Iceberg fixtures verify retained sources, alert identities and
  evidence. The SQL/daemon comparison retains six explicit periodic coverage gaps.
- Support is still incomplete: raw flat/native JSON keywords, other runtime attributes,
  incremental state and arbitrary late arrivals retain restrictions. Per-trigger
  correlation output supports suppression/reset, per-group retention, original-event
  display and microsecond clocks. See the
  [support matrix](docs/rule-support.md) and [backend reference](docs/clickhouse.md).
- A [pinned hot MergeTree comparison with pySigma/Elasticsearch](docs/performance.md) separates
  conversion from actual query execution, with exact result admission and
  synthetic cases up to one million events. Qualified numeric execution is
  **2.2–2.3× faster** than the preceding qualified path and within **2–6%** of
  pySigma ClickHouse on the numeric predicate; mixed lists and correlations
  retain gaps. These are fixture results, not production throughput. The separate [experimental SQL laboratory](experimental/sql-performance/README.md)
  measures isolated optimization candidates without changing the backend.

MIT — [LICENSE](LICENSE). Regular code updates; no packaged releases.
