# RSigma for Antalya

A security team wants to find every Windows command line mentioning PowerShell. Recent events are in a live table and older ones are in an archive. If both contain yesterday’s logs, counting each copy could make a single launch look like repeated activity.

This integration turns a detection written in Sigma, a rule format for log searches, into [ClickHouse SQL](docs/clickhouse.md). It extends [upstream RSigma](https://github.com/timescale/rsigma) for [Altinity Antalya](https://docs.altinity.com/altinityantalya/). The [Rust runner](docs/runner.md) checks which MergeTree tables and Iceberg snapshots the query can read and uses stable event identities to remove overlap before matching. The host must supply those identities and retain the selected data.

**Periodic scans can miss events.** An event can arrive after one query and expire before the next. The host must track coverage, retain history for replay and decide how to correct late data. See [the reproduced gap](docs/known-issues.md#pipeline-coverage-001-gaps-between-periodic-evaluation-windows) and [host recovery](docs/continuous-host.md).

## Supported features

- Sigma detections and filters, including wildcards, regular expressions, CIDR ranges and mapped fields in nested objects or arrays.
- Event and distinct counts, numeric aggregations, and ordered or unordered temporal correlations. Fixed-history replay also supports correlation chains.
- Sliding, tumbling and session windows, event evidence for correlations, and deduplication across overlapping hot and cold sources.

`value_count` counts distinct values exactly by default. Set `-O distinct_mode=hll` only if an estimate can safely change an alert decision. The [rule support matrix](docs/rule-support.md) covers schema requirements and limits.

## Installation

With Git, Python 3.10+ and rustup, install the patched CLI under the checkout. The separate install directory keeps an existing `rsigma` on your `PATH` available for other projects.

```sh
git clone https://github.com/f1b0-gh/rsigma-antalya.git
cd rsigma-antalya
python3 scripts/upstream.py prepare
cargo install --locked --root local/cli --path local/upstream/rsigma/crates/rsigma-cli
```

Convert the [bundled rule](rsigma-data/examples/rule.yml) without connecting to a database.

```sh
local/cli/bin/rsigma backend convert rsigma-data/examples/rule.yml -t clickhouse
```

Look for `SELECT * FROM security_events` and a case-insensitive search for `powershell` in `CommandLine`. A mention in a script argument can match too. Conversion prints a query. Running it against the right Windows process events requires a [source and schema binding](docs/runner.md).

### Build the runner

The runner and `rsigma-data` ship as source. After preparing the [locked upstream tree](docs/upstream.md), restore the verified client bundle once and build the core library.

```sh
python3 rsigma-antalya-runner/scripts/source_bundle.py restore \
  --release rsigma-antalya-runner/dependencies --destination local/rsigma-dependencies
cargo build --locked --manifest-path rsigma-antalya-runner/Cargo.toml --no-default-features
```

Omit `--no-default-features` to enable TLS. Only the separate [LO dispatch adapter](docs/runner-dependencies.md#lo-dispatch) requires Promise, GNAP and Kellnr. See [runner checks](docs/runner.md#checks) and the [architecture guide](ARCHITECTURE.md).

## Performance comparison

The [SOCathlon workflow](https://github.com/f1b0-gh/socathlon/blob/81b1902e9b16d816bca567669b49eb260e6827f4/.github/workflows/search-comparison.yml) pins RSigma Antalya at `b4306ad2`. Each engine had two CPUs and 4 GiB. The first five rows show the range of two hosted session medians **in milliseconds** for queries including HTTP and decoding. They exclude the runner, preparation and index builds. The count and URL workloads use a million events. The regex workload uses 13,009 source occurrences.

The substring count uses a single field with eight repeated values. The projection reads eight precomputed frequency rows. The scan reads a million rows, and Lucene was faster than that scan. The projection cannot return individual matching events.

| Workload | RSigma hot (ClickHouse) | RSigma cold (Iceberg) | pySigma ES\|QL | Elasticsearch Lucene |
| --- | ---: | ---: | ---: | ---: |
| Substring count only (500,000 matches) | scan 10.29–12.31 · projection 3.95–4.23 | 14.57–18.28 | 15.15–16.13 | 6.32–6.45 |
| URL substring (144 occurrences) | 28.22–34.44 | scan 51.73–54.82 · indexed 33.40–35.11 | 65.28–68.07 | 52.47–55.66 |
| Scoped regex (49 hours, 9 events) | 6.38–6.43 | 18.94–19.57 | 14.72–16.79 | pySigma 7.73–8.89 · native 6.74–8.63 |
| Event count by group | 24.84–27.16 | 30.31–33.44 | 42.31–44.16 | unsupported |
| Distinct scan (500,000 values in one group) | exact 33.57–33.94 · approx 32.81–32.97 | exact 38.43–38.92 · approx 38.13–39.08 | exact unsupported · approx 29.33–31.95 | unsupported |
| [Local runner, three correlations with evidence](docs/performance.md#time-to-confirmed-completion) | 4.49 s / 8.43 s | 4.95 s / 12.05 s | unmeasured | unmeasured |

The last row measures a separate local workload **in seconds**. One client scanned a million events and returned 2,931 findings with 93,750 contributions. The two medians use 1 s / 7.5 s query-log flush intervals. Timing starts with compiled deployments and includes planning, execution, terminal confirmation and evidence encoding. It excludes downstream publication.

[Full results and CI runs](docs/performance.md#hosted-readme-benchmarks) · [Previous comparison](https://github.com/f1b0-gh/rsigma-antalya/blob/38acbf72f65c18483927cc7a66a37432be192fb1/README.md#performance-comparison)

## How it integrates

| Sensor | Ingestion | Iceberg | RSigma on Antalya | SIEM |
|---|---|---|---|---|
| Forward EVTX or JSON. | Keep the original. Decode EVTX with Debinarizr and normalize both inputs with Normalizr. | Publish a snapshot. | Read the snapshot and evaluate Sigma rules. | Alertr publishes verified alerts to PostgreSQL or Elasticsearch. |

Detectr can assess findings before delivery. The host coordinates scheduling, retries and publication. See [host integration](docs/continuous-host.md) and the [documentation index](docs/README.md).

[Apache 2.0 license](LICENSE) · [Upstream MIT license](docs/upstream.md#upstream-license) · [Rust crate reference](docs/rust-crates.md)
