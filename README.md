# RSigma for Antalya

Execute Sigma detection and correlation rules as SQL on
[Altinity Antalya](https://docs.altinity.com/altinityantalya/), over MergeTree data
or explicit Iceberg snapshots. This project adds the ClickHouse backend, data
contracts and execution adapter to [upstream RSigma](https://github.com/timescale/rsigma).

This repository keeps our integration code and patches; pinned upstream sources
are reconstructed under ignored `local/`. See the [upstream workflow](docs/upstream.md).

## Run

Requires Git, Python 3.10+, Jujutsu and rustup; the Rust toolchain is pinned.

```sh
jj git clone https://github.com/f1b0-gh/rsigma-antalya.git
cd rsigma-antalya
python3 scripts/upstream.py prepare
cargo run --locked --manifest-path local/upstream/rsigma/Cargo.toml -p rsigma -- \
  backend convert /path/to/rules -t clickhouse
```

This generates SQL. Follow the [runner setup](rsigma-antalya-runner/README.md)
to execute it against Antalya, and the [data contracts](rsigma-data/README.md)
to map event fields. See [SQL tests](tests/sigma-execution/README.md) to run
the correctness matrix locally.

## Results and limits

Detection rules and supported count, numeric and temporal correlations execute in
SQL. The exact-mode correctness matrix covers **1,180 fixtures**, with **2,302
executable profiles and 2 expected refusals**. Distinct counts use **approx**
by default; select `distinct_mode=exact` for exact cardinality.

Coverage remains incomplete, particularly for some runtime attributes, incremental
state and arbitrary late arrivals. See the [rule support matrix](docs/rule-support.md),
[execution contract](docs/execution-contract.md) and [qualification limits](docs/known-issues.md).
For event-evaluation deployments, see [daemon operations](docs/daemon-operations.md)
for HTTP admission, supervision, checkpointing and optional transport checks.
The [HTTP qualification harness](tests/http-performance/README.md) checks exact
outputs and paired performance, with explicit rejection of contaminated measurements.
The optional [ATT&CK context enricher](docs/attack-detection-strategies.md) attaches
prepared Detection Strategy and Analytic references with separately retained details.
The [Sigma registry integration](sigma-registry.md) prepares immutable local Git
packages with Lookout PostgreSQL exceptions and admission validity for SQL execution.
The [continuous host contract](docs/continuous-host.md) connects durable scheduling
to selectable PostgreSQL/Elasticsearch delivery. The [local deployment and
synthetic historical qualification](docs/deployment-qualification.md) provides
container restart checks and reproducible functional and volume workloads.

## Performance comparison

Same **1 million events**, **4 GiB / 2 CPUs per query engine**. Query medians in
**milliseconds, sessions A / B**, including HTTP/JSON. Iceberg scans four time-ordered
files on local S3.

| Workload | RSigma hot | RSigma Iceberg | RSigma Iceberg catalog | pySigma hot | pySigma ES\|QL | pySigma Lucene |
|---|---:|---:|---:|---:|---:|---:|
| Substring detection | 29.27 / 30.81 | 54.76 / 67.71 | 91.70 / 81.31 | 57.57 / 56.90 | 41.78 / 57.17 | 14.57 / 19.92 |
| Event count | 95.33 / 95.21 | 114.43 / 92.19 | 173.78 / 126.28 | — | 139.89 / 110.34 | — |
| Distinct, exact | 100.59 / 79.10 | 109.36 / 79.58 | 135.83 / 106.30 | — | — | — |
| Distinct, approx | 114.64 / 96.13 | 118.71 / 128.04 | 156.41 / 143.88 | — | 182.38 / 150.25 | — |

“—” means an unsupported output contract. See [methodology and limits](docs/performance.md).

Apache 2.0 — [LICENSE](LICENSE). Regular code updates; no packaged releases.
