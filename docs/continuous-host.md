# Continuous host scheduling and configurable alert delivery

Pipelinr's independent `crates/pipelinr-continuous` and `crates/pipelinr-alerts`
host packages supply durable scheduling/publication coordination and selectable
PostgreSQL or Elasticsearch delivery. Their dependencies remain outside the
portable RSigma runner and finite Detectr worker. They do not replace the
installed Tasks executor or authorize SQL. See the existing
[runner consumer contract](runner-consumer.md) for that boundary.

The controller's `Executor` adapter prepares, executes and reconciles an original
finite host task. Preparation must be idempotent for its work identity and cannot
dispatch. A recovery receipt is retained in the local SQLite spool before first
dispatch. The adapter must preserve the exact source manifest, current authority,
rule-derived history, completion checks and drained results. An uncertain result
remains pending; only authoritative confirmation that the original task never
started permits dispatch. Reconciliation can recover a completed result after its
original admission lease expires, but cannot use that expired lease to start work.
For an expired task confirmed never started, the host's `renew` hook atomically
retires the old preparation and returns an idempotent replacement under current
authority. The controller requires the same frozen source and retains the new
receipt before dispatch. Pending or completed tasks cannot take this path. A host
without renewal support explicitly leaves the work pending for operator recovery.

`Controller::run_until` drives this contract continuously, with bounded polling,
explicit error observations and cancellation. SQLite uses exclusive process
ownership and full synchronous WAL commits. Opening a missing database never
silently creates a replacement. The forward cursor advances only after a complete
result and every alert's delivery are confirmed. Successful zero-match results
also advance it. Delayed inputs outside the allowed lateness require an explicit
correction of a committed grid interval, identified by a new snapshot key.
Corrections retain the forward cursor. The host chooses stable occurrence/rule
alert identities; a work ID is not a universal alert deduplication key.

The spool bounds pending intervals, alerts per result, encoded results and raw
receipt size. Completed corrections have a separate 1,024-receipt ceiling and an
explicit archive operation. The host archives original task/source receipts;
the scheduler retains its latest forward completion and cannot substitute for
that audit history. Use a private owned state directory and keep the same spool
through service restarts. This is a single-host adapter, not a distributed lease
or high-availability storage implementation.

## Select a destination

Pass one strict configuration to `ConfiguredDestination::new`. A PostgreSQL example:

```json
{
  "destination": "postgresql",
  "connection_string": "host=127.0.0.1 port=5432 user=delivery dbname=alerts sslmode=disable",
  "timeout_ms": 10000,
  "max_in_flight": 4
}
```

Or Elasticsearch:

```json
{
  "destination": "elasticsearch",
  "endpoint": "https://alerts.example.test",
  "index": "sigma-alerts-v1",
  "api_key": "deployment-provided-secret",
  "timeout_ms": 10000,
  "max_in_flight": 4
}
```

Provision the selected schema/index using the files shipped with `pipelinr-alerts`.
Keep configuration credentials outside rule packages and logs. PostgreSQL currently
requires a protected local connection or TLS tunnel; `sslmode=require` is refused
rather than downgraded. Elasticsearch HTTPS uses the client's Web PKI roots. Its destination
must be a stable concrete index, not a rolling alias/data stream. Payloads are
retained verbatim in an envelope; Elasticsearch payload strings are not indexed.

Both destinations use tenant-scoped immutable identities, exact content comparison,
bounded transport capacity and deadlines. Different content under an existing
identity is a conflict, never an overwrite. PostgreSQL sessions and HTTP connections
are reused. After interruption or uncertain delivery, the controller reconciles
the original batch before retry. A stable target fingerprint excludes credentials
but pins server/database/index identity; rotating a password is supported, silently
moving pending work to a different destination is refused.

## Registry admission and qualification limits

The [activation bridge](registry-activation.md) publishes a local atomic manifest.
`pipelinr_continuous::activation::ActivePackage::load` checks owner-controlled paths,
scope, trusted runner configuration, semantic revision, exact package bytes and
lease at batch admission. The installed executor must compile those exact bytes
and recheck current authority and expiry at actual dispatch. Lease-only refresh
preserves semantic compatibility; a rule/exception change requires an explicit
new deployment/state decision, following [registry execution](registry-runner.md).

The controller tests exercise restart, uncertain execution, delivery reply loss,
expiry, late corrections, cancellation and invalid retained state. Live tests use
the real destinations with a synthetic finite executor. They establish the host
adapter's persistence protocol, not an installed LO/GNAP deployment or end-to-end
continuous SQL detection. Wiring a concrete installed executor to this public
interface and qualifying its source retention remain deployment responsibilities.

The [deployment harness](deployment-qualification.md) separately checks daemon
transports, TLS, SQLite and supervision. HTTP enqueue acknowledgement is not a
durable alert-delivery acknowledgement. Transport and scheduler costs must be
measured separately from matching. A loaded-host diagnostic cannot establish
performance nonregression; use the existing admitted paired performance harness.
