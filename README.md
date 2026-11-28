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
The [exception registry](sigma-registry.md) combines Git-managed rules with
PostgreSQL-managed Sigma exceptions and documents the current integration limits.

## Performance comparison

Same **1 million events**, **4 GiB / 2 CPUs per query engine**. Query medians in
**milliseconds, sessions A / B**, including HTTP/JSON.

| Workload | RSigma hot | RSigma Iceberg | pySigma hot | pySigma ES\|QL | pySigma Lucene |
|---|---:|---:|---:|---:|---:|
| Substring detection | 29.27 / 30.81 | 54.76 / 67.71 | 57.57 / 56.90 | 41.78 / 57.17 | 14.57 / 19.92 |
| Event count | 95.33 / 95.21 | 114.43 / 92.19 | — | 139.89 / 110.34 | — |
| Distinct, exact | 100.59 / 79.10 | 109.36 / 79.58 | — | — | — |
| Distinct, approx | 114.64 / 96.13 | 118.71 / 128.04 | — | 182.38 / 150.25 | — |

RSigma Iceberg uses a direct snapshot read for routine rule runs and replay. This
benchmark reads four time-ordered files on local S3. [Iceberg read paths](docs/iceberg-read-pin.md#choosing-a-read-path)

“—” means an unsupported output contract. See [methodology and limits](docs/performance.md).

Apache 2.0 — [LICENSE](LICENSE). Regular code updates; no packaged releases.

The [continuous host contract](docs/continuous-host.md) describes governed LO Tasks
execution and selectable PostgreSQL/Elasticsearch delivery. The
[local qualification harness](docs/deployment-qualification.md) retains the
deterministic synthetic scenarios and explicit daemon/delivery boundaries.
