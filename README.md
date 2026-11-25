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

For a real streaming-versus-SQL interface campaign, see the
[pipeline comparison](tests/pipeline-comparison/README.md). The separate
[Promise recovery experiment](experimental/promise-recovery/README.md) tests
checkpoint gaps, durable replay and duplicate alert delivery.

## Results and limits

- Detection predicates, nested events, count/numeric/temporal correlations,
  sliding/tumbling/session windows and supported correlation chains execute in SQL.
- Local validation: **1,200 SQL case/profile executions passed on Antalya**,
  plus **2 expected rejections** for undeclared rule references. Runner tests cover
  HTTP execution and Iceberg snapshots, including hot/cold overlap and
  64 ECSpect projection combinations.
- Support is still incomplete: raw flat/native JSON keywords, some modifiers and
  chain shapes, incremental state and late arrivals retain restrictions. See the
  [support matrix](docs/rule-support.md) and [backend reference](docs/clickhouse.md).
- No production throughput or pySigma/Elasticsearch performance comparison has
  been established.

MIT — [LICENSE](LICENSE). Regular code updates; no packaged releases.
