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

The host selects exact approved V1 registry package bytes and supplies a trusted
scope and compilation context. `Deployment::compile_registry` validates the
package and fixed physical Normalizr site mapping; its result is the existing
`SqlConfig.deployment`. Use `compile_registry_observation` for an explicitly
selected exception/revision observation stream. A candidate stream is separate
from alert publication and retains its observation identity.

The runner carries the package digest, generation, context and exclusive lease
through preparation, authorization, actual dispatch and retained run evidence.
The LO adapter clamps preparation to this lease and the receiver's refusal bound.
An expired package cannot authorize a replacement task. Retained completed work
can reconcile under its original receipts without issuing another SELECT.
Reopening governed state requires `restore_registry` and the expected scope and
context; ordinary restoration cannot silently discard registry governance.
See [governed execution](runner-consumer.md#governed-site-exceptions) and the
[registry model](../sigma-registry.md) for qualification and refresh responsibilities.

The controller tests exercise restart, uncertain execution, delivery reply loss,
expiry, late corrections, cancellation and invalid retained state. Its original
live destination tests use a synthetic finite executor. The separate
`pipelinr-continuous-lo` package connects this interface to the actual LO Tasks
network-provider protocol and the bounded Antalya runner.

## LO Tasks SQL adapter

Use `pipelinr_continuous_lo::LoExecutor` as the controller's executor and retain
`ConfiguredDestination` for PostgreSQL or Elasticsearch publication. The optional
host package keeps LO, SQL transport and retained result dependencies outside the
portable controller. It uses the runner's `Deployment`, `MatchRun` and `RunIntent`;
it does not reconstruct executable SQL from an untrusted plan document. Set the
controller revision with `controller_revision(&deployment)`: the runner exposes a
versioned artifact identifier, while the controller requires its validated digest.

The trusted installation supplies original LO engines and custody, current claims,
source-policy guards, receiver credentials and reviewed deployment/source settings.
Those capabilities are selected by the host, never granted by the controller's
serialized preparation receipt. `create` explicitly provisions private adapter
state; `open` only reopens the original state and configuration. Missing state is
an error, not permission to create another task.

Preparation retains an original task and query identity without dispatch. SQL
emission occurs inside `Engine::emit_network_dispatch`, under the original LO
permit and current installed source policy. Source/identity preparation and
terminal-status queries are separate host-authorized control operations. SQL EOF
alone is insufficient: the adapter verifies remote completion, drains the result
cursor, retains bounded output bytes and obtains the original LO provider's
confirmed receipt before exposing a completion to the controller. Successful
zero-match results follow the same path. The completion's `evaluated` field counts
returned SQL rows, not every input event examined by the database.

Reopening can recover retained verified results without another SELECT, including
when publication has not finished. A query-log success with lost result rows cannot
recover those rows and remains pending. Missing query-log entries do not prove
nonexecution. The preparation's local start deadline accounts for the frozen
receiver credential; the remote receiver refusal cutoff remains a separate permit
bound. Renewal applies only to an original task whose dispatch history proves it
never started; it durably retires the old preparation and selects an idempotent
replacement for the same work and frozen source.

This adapter supports the existing receiver-bounded SQL permit profile. The
runner refuses owner-fenced SQL permits because the current Antalya receiver does
not validate that ownership fence. Pipelinr's native ingestion service uses a
different installation protocol and does not become a SQL service by enabling
this crate. No permissive authority implementation or production custody is
installed by the adapter.

Create the spool with `Controller::create_bound` and the original executor's
`installation_pin()`. The host binds its custody, deployment and immutable source
before preparation. For a quiescent change use `Controller::handover` with the
committed cursor, original pin, installed successor and rule-derived history.
The successor validates its actual next interval before cutover. A source-only
change can preserve the rule revision. The original LO ledger, deployment, frozen
source and receipt store remain in custody after cutover.

If the controller lost the original preparation reply, the same host can recover
that exact installed receipt after expiry. New execution still requires current
authorization. For a single unpublished forward interval with no recoverable
stage, `Controller::replay_forward` admits a separate read against the same
frozen source under a freshly installed executor. Its single commit retains the
old work, original preparation or uncertainty, new work and approval identity.
If a confirmed read lost its rows, the linked proof retains the complete
original provider receipt and result digest. An unbound legacy spool with one
prepared row can bind only after authenticating that exact original task in its
retained custody. A legacy row lacking preparation cannot acquire a source pin
through that migration.
Started or uncertain publication stays with the original output. The installation
owns immutable source retention, policy and scheduler history.

The adapter's disposable live qualification uses actual LO Tasks, Antalya and a
PostgreSQL destination. It checks exact query counts across cold recovery, empty
results, stable correction payloads, unstarted renewal, admission refusals and
uncertain execution. The fixture uses test custody and credentials; it does not
qualify a production installation or establish performance nonregression.

The [deployment harness](deployment-qualification.md) separately checks daemon
transports, TLS, SQLite and supervision. HTTP enqueue acknowledgement is not a
durable alert-delivery acknowledgement. Transport and scheduler costs must be
measured separately from matching. A loaded-host diagnostic cannot establish
performance nonregression; use the existing admitted paired performance harness.
