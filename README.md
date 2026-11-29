# RSigma for Antalya

## Why this project

This integration lets teams run Sigma rules on [Altinity Antalya](https://docs.altinity.com/altinityantalya/). It extends [upstream RSigma](https://github.com/timescale/rsigma) with a native [ClickHouse SQL backend](docs/clickhouse.md). The [Rust runner](docs/runner.md) executes the generated queries on hot MergeTree tables and pinned Iceberg snapshots.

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

Median query time in milliseconds across two hosted sessions. The single-tier workloads use one million events.

| Workload | Rsigma hot (clickhouse) | Rsigma cold (iceberg) | Antalya hot + cold | pySigma hot | pySigma ES\|QL | Elasticsearch Lucene |
|---|---:|---:|---:|---:|---:|---:|
| Substring count (500,000 matches) | scan 7.81–8.16 · count projection 3.97–4.59 | 13.54–15.20 | not measured | 20.45–25.30 | 14.70–15.83 | 5.62–6.27 |
| URL substring (144 occurrences) | not measured | scan 52.68–53.29 · indexed 29.90–34.72 | not measured | not measured | not measured | 56.87–56.88 |
| Native regex (49 hours, 9 events) | not measured | not measured | exact 17.38–17.59 · prefilter + exact 18.82–19.20 | not measured | not measured | native 9.82–10.42 |
| Event count by group | 27.21–27.59 | 29.48–30.54 | not measured | unsupported | 53.10–58.62 | unsupported |
| Distinct scan (500,000 values in one group) | exact 44.83–53.81 · approx 46.90–47.58 | exact 53.98–55.64 · approx 51.88–54.26 | not measured | unsupported | exact unsupported · approx 45.68–48.29 | unsupported |

[Full results and CI runs](docs/performance.md#hosted-readme-benchmarks) · [Hosted search methodology](https://github.com/f1b0-gh/socathlon/blob/main/docs/search-comparison.md) · [Previous comparison](https://github.com/f1b0-gh/rsigma-antalya/blob/b4306ad219576eca57cc792d6ca7d4653232a1f2/README.md#performance-comparison)

## How it integrates

| Sensor | Ingestion | Iceberg | RSigma on Antalya | SIEM |
|---|---|---|---|---|
| Forward EVTX or JSON. | Keep the original. Decode EVTX with Debinarizr and normalize both inputs with Normalizr. | Publish a snapshot. | Read the snapshot and evaluate Sigma rules. | Pipelinr delivers findings and evidence links to PostgreSQL or Elasticsearch. |

Detectr can triage findings before delivery. See [host integration](docs/continuous-host.md) and the [documentation index](docs/README.md).

[Apache 2.0 license](LICENSE)
