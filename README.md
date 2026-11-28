# RSigma for Antalya

## Why this project

`rsigma-antalya` makes [Altinity Antalya](https://docs.altinity.com/altinityantalya/)
an execution target for [upstream RSigma](https://github.com/timescale/rsigma).
It reuses RSigma’s parser and adds a native [ClickHouse backend](docs/clickhouse.md)
that compiles supported Sigma detections and correlations into SQL.

The [Rust runner](rsigma-antalya-runner/README.md) executes those queries against
MergeTree tables or pinned Iceberg snapshots. To check that the SQL preserves a
rule’s meaning, the integration tests run RSigma’s evaluator and Antalya on the
same events and check both results against the expected matches.

## Supported features

- **Detections and filters.** Combine Sigma selections, match wildcards, regular expressions or CIDR ranges, and apply Sigma Filters to compatible rules.
- **Event fields.** Map Sigma field names to columns and match values inside nested objects and arrays.
- **Correlations.** Count events or distinct values, compute sums, averages, medians and percentiles, and match events in any order or a specified sequence.
- **Windows and chains.** Evaluate sliding, tumbling and session windows. Chain correlations when replaying a fixed event history.
- **Hot and cold execution.** Query MergeTree tables and pinned Iceberg snapshots, deduplicate events where the sources overlap, and identify the events that contributed to a correlation.

See the [rule support matrix](docs/rule-support.md) for schema requirements and execution limits.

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

Query latency on one million events. Each range shows the lower and higher of two session medians, in milliseconds.

| Workload | Rsigma hot (clickhouse) | Rsigma cold (iceberg) | pySigma hot | pySigma ES\|QL | pySigma Lucene |
|---|---:|---:|---:|---:|---:|
| Substring detection (count) | 38.20–40.02 | 60.33–65.26 | 60.16–66.24 | 52.78–61.36 | 18.87–18.89 |
| Event count | 123.12–126.76 | 110.46–131.94 | unsupported | 182.34–213.33 | unsupported |
| Distinct, exact | 104.19–117.02 | 124.05–125.27 | unsupported | unsupported | unsupported |
| Distinct, approx | 111.66–114.13 | 124.33–124.42 | unsupported | 186.05–187.82 | unsupported |

[Benchmark methodology](docs/performance.md#matched-hot-iceberg-and-elasticsearch)

## How it integrates

In Pipelinr’s reference architecture, RSigma evaluates rules on Antalya before alert delivery.

| Sensor → | Ingestion → | Iceberg → | RSigma on Antalya → | SIEM |
|---|---|---|---|---|
| Forward raw EVTX or JSON events. | Keep the original. Debinarizr decodes EVTX to JSON. Normalizr processes both incoming and decoded JSON. | Publish normalized events as a snapshot. | Read the snapshot directly and run Sigma detection and correlation rules. | Pipelinr delivers alerts and evidence links to PostgreSQL or Elasticsearch. |

Detectr can triage findings before delivery. Sensors can also send simple alerts
directly to the SIEM while continuing to forward raw events to ingestion.
See [host integration](docs/continuous-host.md) and the
[documentation index](docs/README.md).

[Apache 2.0 license](LICENSE)
