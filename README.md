# RSigma for Antalya

## Why this project

This integration lets teams run Sigma rules on [Altinity Antalya](https://docs.altinity.com/altinityantalya/). It extends [upstream RSigma](https://github.com/timescale/rsigma) with a native [ClickHouse SQL backend](docs/clickhouse.md). The [Rust runner](rsigma-antalya-runner/README.md) executes the generated queries on hot MergeTree tables and pinned Iceberg snapshots.

## Supported features

- Sigma detections and filters, including wildcards, regular expressions, CIDR ranges and mapped fields in nested objects or arrays.
- Event and distinct counts, numeric aggregations, and ordered or unordered temporal correlations. Fixed-history replay also supports correlation chains.
- Sliding, tumbling and session windows, event evidence for correlations, and deduplication across overlapping hot and cold sources.

See the [rule support matrix](docs/rule-support.md) for the supported combinations and schema requirements.

## Installation

Install the patched CLI with Git, Python 3.10+ and rustup.

```sh
git clone https://github.com/f1b0-gh/rsigma-antalya.git
cd rsigma-antalya
python3 scripts/upstream.py prepare
cargo install --locked --path local/upstream/rsigma/crates/rsigma-cli
```

Convert the bundled PowerShell detection to SQL.

```sh
rsigma backend convert rsigma-data/examples/rule.yml -t clickhouse
```

## Performance comparison

One million events. Ranges span two session medians in milliseconds.

| Workload | Rsigma hot (clickhouse) | Rsigma cold (iceberg) | pySigma hot | pySigma ES\|QL | pySigma Lucene |
| --- | ---: | ---: | ---: | ---: | ---: |
| Substring count (500,000 matches) | 12.49–12.98 | 17.24–19.01 | 23.08–26.86 | 15.27–15.72 | 5.42–6.45 |
| Indexed URL substring (144 matches) | not measured | 35.74–37.24 (44–45% below full scan) | not measured | not measured | not measured |
| Event count by group | 27.21–27.59 | 29.48–30.54 | unsupported | 53.10–58.62 | unsupported |
| Distinct scan (500,000 values in one group) | exact 44.83–53.81 · approx 46.90–47.58 | exact 53.98–55.64 · approx 51.88–54.26 | unsupported | exact unsupported · approx 45.68–48.29 | unsupported |
| Distinct, hot projection (500,000 values in one group) | exact 28.83–29.72 · approx 14.68–14.76 | not measured | not measured | not measured | not measured |

[Full results and CI runs](docs/performance.md#hosted-readme-benchmarks) · [Methodology](docs/performance.md#matched-hot-iceberg-and-elasticsearch)

## How it integrates

| Sensor | Ingestion | Iceberg | RSigma on Antalya | SIEM |
|---|---|---|---|---|
| Forward EVTX or JSON. | Keep the original. Decode EVTX with Debinarizr and normalize both inputs with Normalizr. | Publish a snapshot. | Read the snapshot and evaluate Sigma rules. | Pipelinr delivers findings and evidence links to PostgreSQL or Elasticsearch. |

Detectr can triage findings before delivery. See [host integration](docs/continuous-host.md) and the [documentation index](docs/README.md).

[Apache 2.0 license](LICENSE)
