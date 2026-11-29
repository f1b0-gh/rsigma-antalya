# Test completeness

Use this index to select a test by the claim it can verify. Build the patched
CLI from the [upstream lock](../upstream.lock.json) and record the command,
fixture, executable and service identities with each result. Report executed
cases, expected refusals, default-ignored cases and unavailable services
separately. A reference-only run checks conversion and evaluator output. SQL
execution requires the engine run.

## Original requirements

| ID | What the fixture checks | Run and limits |
|---|---|---|
| T01 | Typed, JSON and hybrid representations of 101 synthetic rows, including 21 matching identities, 17 null files, empty values and dotted paths | [Synthetic storage fixtures](deployment-qualification.md#synthetic-recreation-of-historical-scenarios) |
| T02 | Full-population identity, field and decision comparisons across storage layouts, including shadow materialization | [Storage checks](deployment-qualification.md#representative-numeric-and-nested-storage) and [50M JSON memory limit](known-issues.md#benchmark-json-001-full-population-verification-memory-limit). Latency requires a separate admitted run. |
| T03 | Tenant-scoped 300-rule queries and two streaming MV alternatives, with per-occurrence attribution, version and replay checks | [SQL corpus](../scripts/clickhouse-corpus/README.md) and [ingestion limits](known-issues.md#corpus-mv-001-materialized-ingestion-memory-limits) |
| T04 | Pinned SigmaHQ Webserver rules on labeled requests, checked independently on native and SQL routes. A separate synthetic attack fixture covers correlations. | [Webserver oracle and refusal controls](../tests/sigmahq-web/README.md) and [synthetic scenarios](deployment-qualification.md#synthetic-recreation-of-historical-scenarios) |
| T05 | HTTP body limit, override precedence, exact limit, oversized rejection and enqueue behavior | [Daemon admission](daemon-operations.md#bounded-http-ingestion) |
| T06 | Health, readiness, reload and SQLite restart, including retention of working rules on failed reload | [Daemon selectors](daemon-operations.md#reproduce-the-operational-checks) and [crash fixture](../experimental/promise-recovery/README.md#run) |
| T07 | Analyst disposition capture, generated tuning filters and protection of true positives | [Daemon selectors](daemon-operations.md#reproduce-the-operational-checks) |
| T08 | Rule lint, validation, exemplars and gaps in tagged technique coverage | [Rule-quality gates](rule-quality.md#verify-the-gates) |
| T09 | Dynamic-source refresh, cached fallback and required-source refusal | [Dynamic source tests](daemon-operations.md#optional-transports-and-enrichment) |
| T10 | Local MITRE bundle import and exact technique references on emitted alerts | [Enrichment tests](daemon-operations.md#optional-transports-and-enrichment). Remote synchronization requires separate evidence. |
| T11 | NATS, OTLP and TLS with daemon features enabled | [Transport selectors](daemon-operations.md#optional-transports-and-enrichment) and [packaging checks](deployment-qualification.md). Record whether NATS actually started. |
| T12 | Windows, chains, cardinality, regex, Unicode, field state and compatible scan planning | [Execution matrix](../tests/sigma-execution/README.md), [supported profiles](rule-support.md), [planner](runner-consumer.md#automatically-plan-correlation-scans) and [prefilter proof](../scripts/clickhouse-corpus/README.md#prefilter-limits) |
| T13 | Paired and periodic queries vs. daemon deliveries, late inputs, restart and frozen-source read recovery | [Comparison commands](../tests/pipeline-comparison/README.md), [receipt scope](completeness.md#fixture-proof-limits) and [host selectors](#host-and-source-commands) |
| T14 | Durable publication to PostgreSQL and Elasticsearch, immutable readback after a lost reply, conditional S3 effects and snapshot recovery | [Registry lifecycle](../tests/registry-lifecycle/README.md), [S3 recovery](../experimental/promise-recovery/README.md) and [host selectors](#host-and-source-commands) |
| T15 | Null semantics, measured performance and timing admission for a particular query, source layout and output | [Field comparisons](clickhouse.md#modifier-mapping), [benchmarks](performance.md) and [performance acceptance](#performance-acceptance) |

The volume and attack fixtures use deterministic synthetic data with their own
oracles. The original observations and historical rule identities are
unavailable. Reproducing totals alone cannot establish per-occurrence agreement.

## Extended requirements

- Strategy enrichment checks exact catalogue associations, versioned references
  and alert attachments. [ATT&CK reference contract](attack-detection-strategies.md)
- Governed site exceptions exercise trusted site projection, compiler-specific
  approvals, failed refresh, expiry, successor replay and revocation for each
  destination. [Governance fixture](../tests/registry-lifecycle/README.md)
- Invalid or unsupported input can stop at the record or object boundary.
  Account for source ordinals and retain the original bytes for replay.
  [Normalization boundary](known-issues.md#normalizr-input-001-decode-failures-withhold-valid-neighboring-records)
- Promise shutdown has a five-second process-exit check. Provider-reported
  cleanup failures have their own witness. [Shutdown and cleanup limits](known-issues.md#lo-promise-shutdown-001-graceful-shutdown-deadline)

## Host and source commands

For destination readback run `python3 tests/registry-lifecycle/run.py` once
with `--destination postgresql` and once with `--destination elasticsearch`.
Give each run a new `--evidence` path and the dependencies listed in the
[fixture guide](../tests/registry-lifecycle/README.md#run-locally).

Run the following default-ignored selector from the matching Pipelinr checkout
with its sibling Antalya fixture and an existing private scratch directory.
Select `live_lo_admission_completion_recovery_and_delivery` for the original
PostgreSQL recovery case. Migration selectors also need the retained old
preparations or completions. [LO adapter contract](continuous-host.md#lo-tasks-sql-adapter)

```sh
python3 crates/pipelinr-continuous-lo/scripts/qualify.py \
  --destination postgresql --scratch-root "$QUALIFICATION_SCRATCH" -- \
  cargo test --locked --manifest-path crates/pipelinr-continuous-lo/Cargo.toml \
  --test live -- live_source_handover_correlation_history --ignored --exact --nocapture
```

Pipelinr's `tests/iceberg_recovery.py` takes `--pipelinr PATH`,
`--publication-plan PATH` and `--antalya-image IMAGE`. Set `PIPELINR_TEST_ROOT`
to owned scratch space. The fixture uses the Pipelinr CLI and Detectr's
`publication-plan` binary built with feature `publication` to compare held and
latest snapshots and check changed-snapshot refusal. [Iceberg read binding](iceberg-read-pin.md)

## Fresh Scenar chain

The maintained [pipeline comparison](../tests/pipeline-comparison/README.md)
starts with public Windows XML, an explicit XML-to-JSON adapter and Normalizr.
A full Scenar → EVTX → Debinarizr → Normalizr → Detectr check also needs the
generator, EVTX bridge, pinned tools and independent expected records. This
repository has no standalone fresh-generation or live Scenar harness.

## Historical Scenar replay

The historical Pipelinr Tasks selector
`scenar::frozen_scenar_pair_preserves_native_predicate_through_tasks` requires a
retained executable and public EVTX bundle. Its executable source revision is
unknown. The maintained comparison and fresh CLI chain have different inputs
and cannot reproduce that Tasks result.

## Performance acceptance

HTTP and SQL use separate paired decision protocols. A diagnostic run can
verify the harness on a busy host. An environment refusal yields no performance
decision. Require admitted samples, exact outputs, before/before controls and
the specified confidence bounds before reporting a nonregression result.

- [HTTP run and analysis](../tests/http-performance/README.md#run-and-analyze)
  measure daemon CPU and completed-output wall time.
- [SQL nonregression](../tests/performance/README.md#sql-nonregression-decision)
  measures generated-query request latency for selected cases.
- [Full-runner measurements](../experimental/sql-performance/README.md#runner-correlations-with-complete-evidence)
  include the runner and complete correlation evidence.
