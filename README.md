# RSigma for Antalya

Use the same Sigma detection and correlation rules to search recent events in
ClickHouse MergeTree tables or replay those rules against a retained Apache Iceberg
snapshot. This project extends [upstream RSigma](https://github.com/timescale/rsigma)
with a ClickHouse SQL backend and a runner for [Altinity Antalya](https://docs.altinity.com/altinityantalya/).

## Installation

Installing the CLI requires Git, Python 3.10+ and rustup.

```sh
git clone https://github.com/f1b0-gh/rsigma-antalya.git
cd rsigma-antalya
python3 scripts/upstream.py prepare
cargo install --locked --path local/upstream/rsigma/crates/rsigma-cli
```

Verify the installation with the bundled PowerShell detection rule.

```sh
rsigma backend convert rsigma-data/examples/rule.yml -t clickhouse
```

## Performance comparison

| Workload | Rsigma hot (clickhouse) | Rsigma cold (iceberg) | pySigma hot | pySigma ES\|QL | pySigma Lucene |
|---|---:|---:|---:|---:|---:|
| Substring detection | 29.27 / 30.81 | 54.76 / 67.71 | 57.57 / 56.90 | 41.78 / 57.17 | 14.57 / 19.92 |
| Event count | 95.33 / 95.21 | 114.43 / 92.19 | unsupported | 139.89 / 110.34 | unsupported |
| Distinct, exact | 100.59 / 79.10 | 109.36 / 79.58 | unsupported | unsupported | unsupported |
| Distinct, approx | 114.64 / 96.13 | 118.71 / 128.04 | unsupported | 182.38 / 150.25 | unsupported |

[Benchmark methodology](docs/performance.md#matched-hot-iceberg-and-elasticsearch)

[Apache 2.0 license](LICENSE)
