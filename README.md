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

One million events. Ranges span two session medians in milliseconds. Distinct counts show exact / approx.

| Workload | Rsigma hot (clickhouse) | Rsigma cold (iceberg) | pySigma hot | pySigma ES\|QL | pySigma Lucene |
| --- | ---: | ---: | ---: | ---: | ---: |
| Substring count (500,000 matches) | 12.49–12.98 | 17.24–19.01 | 23.08–26.86 | 15.27–15.72 | 5.42–6.45 |
| Indexed URL substring (144 matches) | not measured | 35.74–37.24 (44–45% below full scan) | not measured | not measured | not measured |
| Event count by group | 27.21–27.59 | 29.48–30.54 | unsupported | 53.10–58.62 | unsupported |
| Distinct scan (1–2 values/group) | 24.58–29.50 / 29.97–30.35 | 28.39–28.83 / 29.33–30.25 | unsupported | unsupported / 56.17–58.21 | unsupported |
| Distinct, hot projection (500,000 values in one group) | 24.78–27.34 / 11.20–13.62 | not measured | not measured | not measured | not measured |

[Cross-engine results](https://github.com/f1b0-gh/socathlon/actions/runs/46278547884) · [Iceberg index results](https://github.com/f1b0-gh/socathlon/actions/runs/46278547707) · [Hot projection results](https://github.com/f1b0-gh/rsigma-antalya/actions/runs/46278455114) · [Methodology](docs/performance.md#matched-hot-iceberg-and-elasticsearch)

## How it integrates

| Sensor | Ingestion | Iceberg | RSigma on Antalya | SIEM |
|---|---|---|---|---|
| Forward EVTX or JSON. | Keep the original. Decode EVTX with Debinarizr and normalize both inputs with Normalizr. | Publish a snapshot. | Read the snapshot and evaluate Sigma rules. | Pipelinr delivers findings and evidence links to PostgreSQL or Elasticsearch. |

Detectr can triage findings before delivery. See [host integration](docs/continuous-host.md) and the [documentation index](docs/README.md).

[Apache 2.0 license](LICENSE)
