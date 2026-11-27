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
executable profiles and 2 expected refusals**. Distinct counts use hybrid HyperLogLog
by default; select `distinct_mode=exact` for exact cardinality.

Coverage remains incomplete, particularly for some runtime attributes, incremental
state and arbitrary late arrivals. See the [rule support matrix](docs/rule-support.md),
[execution contract](docs/execution-contract.md) and [qualification limits](docs/known-issues.md).

## Performance comparison

Same **1 million events**, **4 GiB / 2 CPUs per query engine**. Query medians in
**milliseconds, sessions A / B**, including HTTP/JSON. Iceberg scans all 16 files
on local S3.

| Workload | RSigma hot | RSigma Iceberg pin | RSigma Iceberg catalogue | pySigma hot | pySigma ES\|QL | pySigma Lucene |
|---|---:|---:|---:|---:|---:|---:|
| Substring detection | 42.05 / 33.12 | 133.94 / 141.14 | 181.24 / 176.25 | 70.19 / 63.41 | 52.87 / 44.00 | 18.26 / 15.95 |
| Event count | 111.43 / 137.47 | 192.28 / 225.56 | 245.92 / 275.54 | — | 138.72 / 176.70 | — |
| Distinct, exact | 103.62 / 101.21 | 216.07 / 188.11 | 230.67 / 197.08 | — | — | — |
| Distinct, approximate | 120.18 / 92.41 | 251.36 / 193.98 | 294.83 / 178.29 | — | 171.46 / 154.57 | — |

“—” means an unsupported output contract. See [methodology and limits](docs/performance.md).

Apache 2.0 — [LICENSE](LICENSE). Regular code updates; no packaged releases.
