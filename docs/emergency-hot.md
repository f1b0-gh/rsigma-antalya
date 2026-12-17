# Emergency detection on Antalya Hot

This opt-in runner example reads an externally sealed MergeTree batch through a
V2 JSON-text contract. The bundled triage rule finds an `exec` command mentioning
`/etc/sudoers`. [Rule and input fields](../rsigma-antalya-runner/src/deployment/emergency_hot/emergency-sudoers.yml)

## Prepare ingestion

Build from the repository root after [runner setup](runner.md#setup).

```sh
cargo build --locked --manifest-path rsigma-antalya-runner/Cargo.toml \
  --no-default-features --features tls,emergency-hot --example emergency_hot
profile=rsigma-antalya-runner/src/deployment/emergency_hot
hot=rsigma-antalya-runner/target/debug/examples/emergency_hot
"$hot" contract-id "$profile/contract.json"
```

Supply a stream JSON object with `tenant`, `source`, `time_basis` and lowercase
`mapping_sha256`, `schema_sha256` and `implementation_sha256` from the admitted
producer. Supply a stable occurrence ID and raw reference separately.

```json
{"event_id":"partition-7/offset-42","raw_ref":"archive/batch-5/42","event_time_us":5,"ingested_at_us":15}
```

Use `time_basis: "source"` for UTC Unix microseconds from the source, or
`time_basis: "ingestion"` and omit `event_time_us`. Reuse the envelope on retry.
Run the following in a dedicated database for the batch.

```sh
"$hot" row "$profile/contract.json" stream.json envelope.json < original.json > row.jsonl
clickhouse-client --database "$HOT_DATABASE" --queries-file "$profile/schema.sql"
clickhouse-client --database "$HOT_DATABASE" --query "$(cat "$profile/insert.sql")" < row.jsonl
```

`row` keeps the exact input UTF-8 bytes in `payload` and the projected fields
in `rule_payload`. Missing, null and empty values stay distinct. Documents and
encoded projections are limited to 1 MiB. Invalid types, duplicate keys and
oversized integer tokens fail ingestion. The generated identity binds stream,
clock, producer digests and contract. The projection requires original JSON.

## Plan and execute one detection

Finish ingestion, exclude writers/mutations, and retain the table through
execution and recovery. The sealing host attests complete coverage for the
tenant, source, clock and generation. Supply these fields in `request.json`.

| Field | Required contents |
| --- | --- |
| `deployment` | `DeploymentConfig` with tenant, stream, release, rule ID, built example SHA-256 as 32 bytes, origin, cadence, allowed lateness and page limit. |
| `coverage` | Original `stream` object, contract ID, database, physical UUID of `emergency_logs`, and attested `from_us` and `to_us`. |
| `from_us`, `to_us` | One half-open interval on the deployment grid. Coverage must include its rule lookback. |

```sh
"$hot" plan "$profile/contract.json" "$profile/emergency-sudoers.yml" request.json > plan.json
# Supply ANTALYA_URL, ANTALYA_TOKEN, ANTALYA_PRINCIPAL and ANTALYA_RECEIPT from the launcher.
"$hot" scan "$profile/contract.json" "$profile/emergency-sudoers.yml" request.json < plan.json
```

Retain the rule bundle, contract, coverage, plan and original authorization
receipt. `plan` and `scan` check the running compiler. `scan` checks the retained
plan, engine, UUID and schema and drains the result against the original receipt.
It emits the plan, occurrence IDs (possibly empty), receipt ID and completion.

Refusals produce one JSON diagnostic on stderr. Exit 2 signals input or
admission failure, including `coverage_incomplete`, `source_changed`,
`compiler_mismatch` and `rule_incompatible`. An unmapped field appears in the
qualification report. Exit 1 signals an operational failure, such as
`source_check_failed`, `execution_failed` or `completion_unconfirmed`. Reconcile
uncertain work under its original receipt before retrying.

## Embed and remove

Use `coverage.select(&contract)` for the source manifest and
`Deployment::prepare_emergency_hot(&selected, interval)` for the qualification
report and deployment-bound stateless query. The host owns LO authorization,
durable receipts, recovery and publication. Reconcile pending work and retain
its evidence before releasing the dedicated table. Run the offline and live CLI
cases from the repository root after building the example.

```sh
python3 "$profile/test_cli.py" -v
python3 local/rsigma-dependencies/antalya-rs/scripts/fixture.py --framed python3 "$profile/test_cli.py" -v
```
