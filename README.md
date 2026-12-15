# RSigma for Antalya

## Why this project

This integration lets teams run Sigma rules on [Altinity Antalya](https://docs.altinity.com/altinityantalya/). It extends [upstream RSigma](https://github.com/timescale/rsigma) with a native [ClickHouse SQL backend](docs/clickhouse.md). The [Rust runner](docs/runner.md) executes the generated queries on hot MergeTree tables and pinned Iceberg snapshots.

The Antalya runner and `rsigma-data` are distributed as source. Prepare the locked upstream RSigma tree before building the runner. The [upstream lock](upstream.lock.json) identifies the upstream commit, patch SHA-256 and reconstructed tree. The [preparation procedure](docs/upstream.md) verifies those inputs. The performance table below records hosted runs of specific configurations.

Building the runner's task dispatch feature requires access to the pinned
Promise sources and to the LO Rustls 0.23.49 provider on Kellnr. The runner's
standalone Cargo lockfile records their revisions.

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

Query times in milliseconds, shown as the range of two hosted session medians.

| Workload | RSigma hot (ClickHouse) | RSigma cold (Iceberg) | pySigma ES\|QL | Elasticsearch Lucene |
| --- | ---: | ---: | ---: | ---: |
| Substring count (500,000 matches) | scan 10.29–12.31 · projection 3.95–4.23 | 14.57–18.28 | 15.15–16.13 | 6.32–6.45 |
| URL substring (144 occurrences) | 28.22–34.44 | scan 51.73–54.82 · indexed 33.40–35.11 | 65.28–68.07 | 52.47–55.66 |
| Scoped regex (49 hours, 9 events) | 6.38–6.43 | 18.94–19.57 | 14.72–16.79 | pySigma 7.73–8.89 · native 6.74–8.63 |
| Event count by group | 24.84–27.16 | 30.31–33.44 | 42.31–44.16 | unsupported |
| Distinct scan (500,000 values in one group) | exact 33.57–33.94 · approx 32.81–32.97 | exact 38.43–38.92 · approx 38.13–39.08 | exact unsupported · approx 29.33–31.95 | unsupported |

[Full results and CI runs](docs/performance.md#hosted-readme-benchmarks) · [Previous comparison](https://github.com/f1b0-gh/rsigma-antalya/blob/38acbf72f65c18483927cc7a66a37432be192fb1/README.md#performance-comparison)

## How it integrates

| Sensor | Ingestion | Iceberg | RSigma on Antalya | SIEM |
|---|---|---|---|---|
| Forward EVTX or JSON. | Keep the original. Decode EVTX with Debinarizr and normalize both inputs with Normalizr. | Publish a snapshot. | Read the snapshot and evaluate Sigma rules. | Pipelinr delivers findings and evidence links to PostgreSQL or Elasticsearch. |

Detectr can triage findings before delivery. See [host integration](docs/continuous-host.md) and the [documentation index](docs/README.md).

[Apache 2.0 license](LICENSE)

[Rust crate reference](docs/rust-crates.md)
