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
- Local validation: **1,713 SQL executions and 2 expected refusals**, plus
  **21 Unicode/CRLF regex profiles**, **36 signed-clock profiles**, **18 SQL/daemon scenarios and 3 clock-boundary
  cases** using actual Normalizr output. Six periodic scenarios retain explicit coverage gaps. Runner tests
  cover native ECSpect Parquet and Iceberg snapshots with hot/cold overlap.
- Support is still incomplete: raw flat/native JSON keywords, per-event chain
  output, runtime correlation options, incremental state and late arrivals retain
  restrictions. See the
  [support matrix](docs/rule-support.md) and [backend reference](docs/clickhouse.md).
- No production throughput or pySigma/Elasticsearch performance comparison has
  been established.

MIT — [LICENSE](LICENSE). Regular code updates; no packaged releases.
