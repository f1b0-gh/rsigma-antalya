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

Median query times in milliseconds on one million events. Ranges span two sessions. Iceberg index gains use the same scan without the index as the baseline.

| Workload | Rsigma hot (clickhouse) | Rsigma cold (iceberg) | pySigma hot | pySigma ES\|QL | pySigma Lucene |
| --- | ---: | ---: | ---: | ---: | ---: |
| Substring detection (count) | 12.80–12.88 | 16.63–19.74 | 16.95–23.02 | 14.20–16.09 | 5.31–6.08 |
| Selective `host` substring (144 events) | not measured | 27.79–29.60 with index (37–40% faster) | not measured | not measured | not measured |
| Selective `url` substring (144 events) | not measured | 29.15–30.49 with index (36–43% faster) | not measured | not measured | not measured |
| Event count | 28.34–28.63 | 31.65–31.85 | unsupported | 57.67–65.92 | unsupported |
| Distinct, exact (scan, 1–2 values/group) | 24.05–24.12 | 29.46–30.17 | unsupported | unsupported | unsupported |
| Distinct, approx (scan, 1–2 values/group) | 29.59–29.66 | 27.58–30.82 | unsupported | 55.53–57.59 | unsupported |
| Distinct, hot projection (1–2 values/group) | 8.54 exact · 8.48 approx | not measured | not measured | not measured | not measured |
| Distinct, hot projection (500,000 values/group) | 24.36 exact · 11.62 approx | not measured | not measured | not measured | not measured |

[SOCathlon cross-engine results](https://github.com/f1b0-gh/socathlon/actions/runs/46235492377) · [Hot projection results](https://github.com/f1b0-gh/rsigma-antalya/actions/runs/46276447800) · [Iceberg index results](https://github.com/f1b0-gh/socathlon/actions/runs/46246420986) · [Methodology](docs/performance.md#matched-hot-iceberg-and-elasticsearch)

## How it integrates

| Sensor | Ingestion | Iceberg | RSigma on Antalya | SIEM |
|---|---|---|---|---|
| Forward EVTX or JSON. | Keep the original. Decode EVTX with Debinarizr and normalize both inputs with Normalizr. | Publish a snapshot. | Read the snapshot and evaluate Sigma rules. | Pipelinr delivers findings and evidence links to PostgreSQL or Elasticsearch. |

Detectr can triage findings before delivery. See [host integration](docs/continuous-host.md) and the [documentation index](docs/README.md).

[Apache 2.0 license](LICENSE)
