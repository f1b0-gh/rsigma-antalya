# Runner consumer contract

Detectr can use the runner as a finite detection worker. Pipelinr owns durable
work, scheduling, retries, S3 publication and completeness accounting. The
runner owns bounded query execution and decoding; it has no task database.

## Prepare and retain

Use `prepare_scan` or `data::prepare_qualified_scan` with the retained source
manifest, explicit window and rule collection. Incompatibility must stop
preparation with its typed report or error. Keep the entire `PreparedSelect`:
SQL, typed parameters, required settings, database, rule identity and source
binding belong together. SQL text alone is not an executable handoff.
The prepared settings also retain correlation planning defaults. Host options
can override those implicit defaults; an explicit backend/host disagreement is
still rejected before authorization. Retain the resulting effective settings.

For versioned occurrence output, compile a `Deployment`, authorize its prepared
query, and create `MatchRun` with the host's retained logical run identity.
Retain `MatchRun::descriptor()` and its intent digest. The host supplies and
verifies data-contract/mapping identities; merely recording those hashes does
not prove source conformance.

`Runner::admit` allocates a local attempt. `Runner::prepare` returns its
`RecoveryReceipt` before data dispatch. Persist the endpoint, query ID, marker,
principal and optional `log_since` before calling `start` or `complete`.
Restoring that receipt permits reconciliation, not authorization to execute a
new query. Retain host authorization separately. Credentials are not part of
the persisted receipt.

## Complete, decode and publish

HTTP admission and Arrow EOF are insufficient. Only `take_verified` exposes a
result after verified remote completion. `MatchRun::decode` binds that result
to the original retained receipt and query context. Consume `next_draft` until
it returns `None`; a decoding failure or an unfinished cursor cannot produce
`OutputCompletion`. A fully decoded zero-match query produces a completion
record with zero matches.

The serialized `RunDescriptor`, `MatchEnvelope` and `OutputCompletion` each use
`version: 1`. These are separate from source-manifest and evaluator-snapshot
versions. Consumers must check the record's version and schema in its expected
context; an output completion is neither an S3 commit nor a task acknowledgement.
Store contribution/event evidence and output envelopes before advancing host
progress. Every required query needs its own completion, including zero matches.

In a multi-query job, a later query's failure does not invalidate an earlier
verified result. Retain that success and the failing attempt's typed cause;
do not mark the whole job complete. `Unknown` means remote execution may still
be running. It retains capacity and cannot publish rows or be retired. Use
`cancel`/`reconcile` and preserve the original receipt before deciding whether a
new attempt is permitted. Confirmed cancellation does not prove that downstream
publication never occurred.

## Qualification

`tests/execution.rs` exercises prepared receipts, completion gating, truncated
responses, cancellation, unknown execution and preservation of earlier results
after a later query fails. `tests/live_antalya/output.rs` checks the public
decoding/output path against the actual engine, including zero matches and
unfinished-cursor refusal. Run the runner checks and live fixture described in
the [runner guide](../rsigma-antalya-runner/README.md).

The [pipeline comparison](../tests/pipeline-comparison/README.md) independently
qualifies actual Normalizr v3 nested JSON, dotted rule paths, Windows path
matching and occurrence identity. Its explicit fixture adapter converts public
XML to Windows JSON; it does not qualify a binary EVTX decoder.

Detectr's `plan-sql` CLI emits a reviewable SQL plan, not an executable handoff.
Its library `prepare_sql` instead retains the complete `PreparedSelect` in a
`SqlTask`. Authorization returns the runner's approved query and a result binding;
`SqlResultBinding::decode` checks the verified result against the original retained
recovery receipt. The host still drives dispatch, completion and reconciliation.

The current Detectr SQL profile admits stateless detection rules over sealed hot
sources with version-1 manifests. Iceberg and stateful SQL correlations are runner
capabilities outside that consumer profile. These RSigma runner tests do not
establish Detectr/S3 end-to-end recovery or distributed worker fencing; qualify
the consumer and its retained host artifacts separately.
