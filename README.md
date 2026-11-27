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

## Performance summary

**1 million events on every route; 4 GiB and 2 CPUs per query engine.** Client median
milliseconds in two fresh sessions A / B, including HTTP and JSON decoding.
Iceberg uses an explicit metadata binding on local S3: 16 Parquet files, full-span
scans. Detection returns counts; correlations return complete bucket/group/count
results. Hot MergeTree has no text index.

| Workload | RSigma hot | RSigma Iceberg | pySigma → ES\|QL | pySigma → Lucene |
|---|---:|---:|---:|---:|
| Substring detection | 42.05 / 33.12 | 133.94 / 141.14 | 52.87 / 44.00 | 18.26 / 15.95 |
| Event count | 111.43 / 137.47 | 192.28 / 225.56 | 138.72 / 176.70 | — |
| Distinct, exact | 103.62 / 101.21 | 216.07 / 188.11 | — | — |
| Distinct, approximate | 120.18 / 92.41 | 251.36 / 193.98 | 171.46 / 154.57 | — |

All outputs match the fixture oracle. Approximate distinct compares hybrid HLL
with ES|QL HLL++; this small-cardinality fixture does not qualify estimation error.
“—” means the pySigma route does not provide the required output contract.
Iceberg is slower on these broad scans; shared-host timings do not establish a
universal ranking or end-to-end runner throughput.

See [methodology, resource budgets and exclusions](docs/performance.md#matched-hot-iceberg-and-elasticsearch),
[maintained optimizations](docs/optimizations.md) and the separate
[Iceberg shared-scan benchmark](iceberg-optim.md#combined-million-event-catalog).

MIT — [LICENSE](LICENSE). Regular code updates; no packaged releases.
