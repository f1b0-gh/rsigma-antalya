# Continuous host scheduling and alert delivery

Pipelinr's `pipelinr-continuous` coordinates finite tasks and a local SQLite
spool. `pipelinr-alerts` delivers confirmed results to PostgreSQL or
Elasticsearch. The installed executor owns task authority and original source
and execution receipts. [Runner handoff](runner-consumer.md)

1. Prepare idempotently for a work identity. Retain the frozen source, rule
   history and original task receipt before first dispatch.
2. On restart reconcile that task. A pending or uncertain result stays pending.
   An authoritative observation that dispatch never started permits a first
   dispatch under current authority. After expiry, `renew` can atomically retire
   the proven-unstarted task and return an idempotent replacement for the same
   work and frozen source. Persist its receipt before dispatch. Without renewal
   support the work requires operator recovery.
3. Stage the fully drained result. Reconcile immutable destination content
   after a lost delivery reply. Advance the forward cursor only after every
   alert is confirmed, or on verified zero-match completion.
4. Correct a committed interval beyond allowed lateness with an explicit new
   snapshot key. The forward cursor stays in place. Choose alert IDs that
   distinguish rule occurrences across retries and corrections.

`Controller::run_until` polls with cancellation and error reporting. Preserve
the private single-owner spool and WAL across restart. Its full synchronous
commits keep task receipts and staged results through process loss. Opening a
missing database fails. The spool limits pending intervals, alerts, result and
receipt bytes, and retains up to 1,024 completed correction receipts before
explicit archival. The host archives original source and task evidence.

## Select a destination

Pass one configuration to `ConfiguredDestination::new`. For PostgreSQL,
provision the shipped schema and use a protected local connection or TLS tunnel.
The adapter refuses `sslmode=require`.

```json
{
  "destination": "postgresql",
  "connection_string": "host=127.0.0.1 port=5432 user=delivery dbname=alerts sslmode=disable",
  "timeout_ms": 10000,
  "max_in_flight": 4
}
```

For Elasticsearch, provision the shipped mapping in a stable concrete index.
HTTPS uses the client's Web PKI roots. The immutable envelope retains payload
strings without indexing their contents.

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

Keep credentials outside packages and logs. Each destination uses bounded
concurrency and deadlines. The same tenant-scoped ID and exact payload can be
reconciled after interruption. Different bytes under the same ID cause a
conflict. The destination fingerprint pins server/database/index identity while
permitting credential rotation.

## Registry admission and qualification limits

Install exact approved V1 bytes under trusted scope and compilation context.
Use `Deployment::compile_registry` for enforcement or
`compile_registry_observation` for a named revision and target detection. Use a
separate publication stream for observations. Reopen governed deployments with
`restore_registry`. Expiry prevents new dispatch and renewal, while recovery may
read original verified results under retained receipts. A failed refresh leaves
the previous expiry in force. [Governed execution](runner-consumer.md#governed-site-exceptions)

## LO Tasks SQL adapter

`pipelinr_continuous_lo::LoExecutor` executes a reviewed `Deployment` using
`MatchRun`, `RunIntent` and the original LO permit. Set the controller revision
with `controller_revision(&deployment)`. The installation supplies current
claims, LO engine and custody, immutable source and history, source policy,
receiver credentials and result observer. Provision the private adapter state
explicitly and reopen it with its original configuration.

The adapter emits SQL inside `Engine::emit_network_dispatch`. Source/schema and
terminal-status checks use separately authorized control operations. Completion
requires a verified remote result, exhausted cursor, retained bounded output and
the original provider's confirmed receipt. `evaluated` counts returned SQL
rows. A terminal query-log entry cannot reconstruct missing rows, and a missing
entry cannot prove the query never ran. Both cases require reconciliation.

A reviewed receiver-bound permit must fit the frozen credential and source
policy. The Antalya receiver does not validate owner-fenced SQL permits. On
handover, finish pending work and quiesce the controller. Verify the successor's
exact source, rule-derived history and next interval at the committed cursor.
Keep the previous ledger, adapter and frozen source available for recovery.

A separately approved forward replay can recover one unpublished interval with
lost rows against the same frozen source. Link old work, original receipt or
uncertainty, new work and approval. Started or uncertain publication must use
the original output. A legacy prepared row can bind only after authenticating
the original task. A legacy row without preparation lacks its source pin.

The repository's governed fixture exercises task reopening, failed refresh,
linked replay, handover and lost-write reconciliation with installed companion
tools. Service credentials and custody are disposable. [Governed fixture](../tests/registry-lifecycle/README.md) ·
[Daemon transport checks](deployment-qualification.md)
