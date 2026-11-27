# Daemon operations

The pinned upstream daemon is an event evaluator, separate from the Antalya SQL
runner. Use the runner for supported SQL scans; use the daemon's own input,
state and delivery contracts when evaluating NDJSON, NATS or OTLP events.

## Bounded HTTP ingestion

`POST /api/v1/events` accepts NDJSON with a default request limit of **2 MiB**.
Set a positive byte limit with `--http-max-body-bytes`, or in an explicit config:

```yaml
daemon:
  input:
    source: http
    http_max_body_bytes: 8388608
```

The explicit CLI value wins over configuration. Zero is invalid. Each nonempty
line retains a **1 MiB** limit, even when the request limit is larger. Both the
request and line-size checks reject with HTTP 413 before any event from that
request is enqueued. Other control-plane endpoints and OTLP retain their own
limits. The request body is buffered; increasing its ceiling increases the
possible per-request allocation, independently of the event queue capacity.

A 200 response reports the number of enqueued lines, not durable evaluation or
alert publication. Invalid JSON reaches the normal parser and optional dead-letter
sink. A channel failure can return 503 with an `accepted` prefix count; do not
interpret it as an atomic rejection. This interface does not provide idempotent
retries or exactly-once delivery.

## Supervision, reload and state

The daemon exposes `/healthz`, `/readyz`, `/metrics`, `/api/v1/status`,
`/api/v1/rules` and `POST /api/v1/reload`. `rsigma engine status --addr
127.0.0.1:9090` is the status client. The Prometheus endpoint includes loaded-rule,
parse-error, processed-event, detection and reload counters.

Use `--strict-rules` to require all rules to load successfully. By default, a
partial valid rule set can load with parse errors reported. A reload where every
rule fails retains the previous working rule set. Readiness alone does not prove
that the requested new rule version was admitted; check rule counts and reload
metrics as well.

Use `--dlq file:///path/to/rejected.ndjson` for parser rejects. A request refused
at the HTTP size boundary was not admitted and does not enter this queue.

`--state-db /path/on/durable-volume/state.db` enables correlation checkpoints.
Retain the same explicit source identity with `--state-source-namespace`,
`--state-source-stream` and `--state-source-generation`. Preserve the SQLite
database and its journal together. The default periodic save interval is 30
seconds (`--state-save-interval`); successful enqueueing is not a checkpoint.
Abrupt termination can lose post-checkpoint evaluation state. Replay and output
acknowledgement remain separate requirements; see the
[execution contract](execution-contract.md).
The [SQLite crash profile](../experimental/promise-recovery/README.md#run)
executes real process kills before and after checkpointing, graceful restart,
duplicate input and a changed-source refusal with retained evidence.

## Optional transports and enrichment

Build from the repository's reconstructed pin, selecting integrations explicitly:

```sh
python3 scripts/upstream.py prepare
cargo build --locked --release --manifest-path local/upstream/rsigma/Cargo.toml \
  -p rsigma --features daemon-nats,daemon-otlp,daemon-tls,stix-enrich,taxii-sync
```

NATS requires its own reachable service. OTLP includes HTTP JSON/protobuf and
compressed input. TLS/mTLS requires the appropriate certificate and trust
configuration. A compiled feature does not establish that a deployed image or
listener enables it.

Dynamic sources are supplied using `--source` and referenced by pipeline
variables. Source configuration declares refresh and error policy; a cached-value
fallback is distinct from accepting a new source revision. Analyst dispositions
and capture are opt-in; capture spools provide replayable true/false-positive
examples for `rule tune --from-dispositions`.
Use the [rule quality gates](rule-quality.md) to check rule changes and their
embedded examples locally or from GitLab.

MITRE/STIX enrichment uses a locally imported store, `--stix-store`, and a
`type: stix` enricher. `attack_technique: true` matches the first technique tag
against an exact `mitre-attack` external reference before limiting results. For
example, `attack.t1059` matches `T1059`, not a sub-technique such as `T1059.001`
or the same identifier from another producer. It is not exhaustive enrichment
of every tag. Generic `text_search` remains a substring search. A store
with custom MITRE objects requires `--stix-store-allow-custom`. Reference updates
and alert delivery need their own retained provenance.
The ATT&CK fixture checks persisted reference import, idempotent reimport,
exact technique selection before pagination and refusal of misleading matches.
For a downloaded reference, retain its original bundle and provenance and import
it with `rsigma taxii store --bundle FILE --store DIR --allow-custom
--output-format json`. Check the exit status and the import/validation report;
allowing custom object types does not disable validation. Select
`type_filter: [attack-pattern]` in the enricher. A local bundle import does not
establish continuous reference refresh or remote TAXII synchronization.
The daemon loads the store at startup. `max_results` limits returned objects,
not store loading or index traversal; size startup and query budgets for the
reference being used.

## Reproduce the operational checks

These suites launch real daemon processes with temporary files and databases.
Use bounded test concurrency on shared hosts and a dedicated temporary directory.
The rule watcher can recurse into a temporary rule file's parent directory:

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

The NATS suite needs Docker and can return early when Docker is unavailable;
retain its output and report that condition separately from executed transport
tests. Passing these checks establishes the exercised local interfaces, not the
original attack pipeline, Kubernetes volume behavior, a GitLab service run or
complete ingestion-to-SIEM delivery.
