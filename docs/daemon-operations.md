# Daemon operations

The pinned RSigma daemon evaluates incoming events. Its input queue, correlation
state and output delivery have separate acknowledgement boundaries. [Execution contract](execution-contract.md)

## Bounded HTTP ingestion

`POST /api/v1/events` accepts NDJSON. The request limit defaults to 2 MiB and
each nonempty line has a 1 MiB limit. Use a positive `--http-max-body-bytes` or
set the limit in the daemon config. An explicit CLI value wins.

```yaml
daemon:
  input:
    source: http
    http_max_body_bytes: 8388608
```

Oversized bodies or lines receive HTTP 413 before any lines from that request
enter the queue. The request is buffered in memory. Other control-plane and OTLP
endpoints have separate limits. HTTP 200 reports lines enqueued. Invalid JSON
can reach the parser and dead-letter sink. HTTP 503 can include an `accepted`
prefix count, so retrying a request can duplicate events.

## Supervision, reload and state

Inspect `/healthz`, `/readyz`, `/metrics`, `/api/v1/status` and `/api/v1/rules`.
Use `rsigma engine status --addr 127.0.0.1:9090` for CLI status and
`POST /api/v1/reload` to reload. Verify rule counts, parse errors and reload
metrics to confirm the intended rules loaded. `--strict-rules` requires every
rule to load. The default accepts partial valid sets. If every rule fails on
reload, the previous set remains active.

`--dlq file:///path/to/rejected.ndjson` records parser rejects. HTTP size
refusals occur before the parser. For correlation checkpoints, use
`--state-db /path/on/durable-volume/state.db`, retain its SQLite journal and
supply the same `--state-source-namespace`, `--state-source-stream` and
`--state-source-generation` across restart. `--state-save-interval` defaults to
30 seconds. Abrupt termination can lose evaluations since the last checkpoint.
[SQLite crash and replay cases](../experimental/promise-recovery/README.md#run)

## Optional transports and enrichment

Build from the reconstructed pin with the integrations needed by the installation.

```sh
python3 scripts/upstream.py prepare
cargo build --locked --release --manifest-path local/upstream/rsigma/Cargo.toml \
  -p rsigma --features daemon-nats,daemon-otlp,daemon-tls,stix-enrich,taxii-sync
```

NATS needs a reachable broker. OTLP supports HTTP JSON/protobuf and compressed
input. TLS/mTLS requires listener certificates and configured trust.
`--source` supplies dynamic sources referenced by pipeline variables, with
declared refresh/error policy. A refresh failure can leave an older cached
value in use. Analyst capture can spool dispositions for
`rule tune --from-dispositions`. [Rule quality gates](rule-quality.md)

For MITRE enrichment, retain the original STIX bundle and provenance and run
`rsigma taxii store --bundle FILE --store DIR --allow-custom --output-format json`.
Check the exit status and import report. Configure `--stix-store`, a `type: stix`
enricher and `type_filter: [attack-pattern]`. A store containing custom objects
also needs `--stix-store-allow-custom`. The daemon loads the store at startup.

`attack_technique: true` selects the first technique tag and matches its exact
`mitre-attack` external reference before applying `max_results`. Thus
`attack.t1059` selects `T1059`. Generic `text_search` uses substring matching.
Budget store loading and traversal separately from returned result count.

## Reproduce the operational checks

Run from the repository root after preparing upstream. Use a dedicated temporary
directory because the rule watcher can recurse into a temporary file's parent.

```sh
mkdir -p local/daemon-test-tmp
export TMPDIR="$(pwd)/local/daemon-test-tmp"
cargo test --locked --manifest-path local/upstream/rsigma/Cargo.toml -p rsigma \
  --test cli_daemon_http_limits --test cli_daemon_http \
  --test cli_daemon_rule_load --test cli_daemon --test cli_daemon_status \
  --test cli_daemon_dynamic --test cli_daemon_capture --test cli_tune \
  --test cli_config -- --test-threads=2

cargo test --locked --manifest-path local/upstream/rsigma/Cargo.toml -p rsigma \
  --features daemon-nats,daemon-otlp,daemon-tls,stix-enrich \
  --test cli_daemon_nats --test cli_daemon_otlp --test cli_daemon_tls \
  --test cli_daemon_stix_enrichment --test cli_daemon_attack_enrichment \
  --test cli_daemon_http_limits -- --test-threads=2 --nocapture
```

The NATS suite may return early when Docker is unavailable. Record that separately
from executed transport checks. The packaged harness covers local process
restart, mandatory TLS client authentication and persisted state. [Deployment qualification](deployment-qualification.md)
