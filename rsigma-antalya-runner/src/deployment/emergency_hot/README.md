# Emergency detection on Antalya Hot

This standalone runner experiment reads externally sealed batches. Pipelinr routes original JSON to native streaming and normalized events to Iceberg.

Use this opt-in profile when ingestion has original JSON but a complete typed
mapping is still in preparation. It reads one sealed MergeTree table through a
v2 JSON-text contract. The bundled detection matches an `exec` command that
mentions `/etc/sudoers`. This is a triage finding. Its rule ID and input
fields are in [emergency-sudoers.yml](emergency-sudoers.yml).

## Prepare ingestion

Build from the repository root after the [runner setup](../../../README.md).

```sh
cargo build --locked --manifest-path rsigma-antalya-runner/Cargo.toml \
  --no-default-features --features tls,emergency-hot --example emergency_hot
profile=rsigma-antalya-runner/src/deployment/emergency_hot
hot=rsigma-antalya-runner/target/debug/examples/emergency_hot
"$hot" contract-id "$profile/contract.json"
```

Ingestion supplies a stream JSON document with `tenant`, `source`, `time_basis`,
`mapping_sha256`, `schema_sha256` and `implementation_sha256`. Use lowercase
hex digests from the admitted Normalizr output or emergency projection receipt.
Supply the occurrence envelope separately. For example:

```json
{"event_id":"partition-7/offset-42","raw_ref":"archive/batch-5/42","event_time_us":5,"ingested_at_us":15}
```

With `time_basis: "source"`, the host supplies the event timestamp in UTC Unix
microseconds. For an ingestion-time evaluation use `time_basis: "ingestion"`
and omit `event_time_us`. Allocate a stable occurrence ID independently of
content. Keep the same envelope when retrying an occurrence.

```sh
"$hot" row "$profile/contract.json" stream.json envelope.json < original.json > row.jsonl
clickhouse-client --database "$HOT_DATABASE" --queries-file "$profile/schema.sql"
clickhouse-client --database "$HOT_DATABASE" --query "$(cat "$profile/insert.sql")" < row.jsonl
```

Use a dedicated database for each sealed batch. `row` validates the original
object, retains its exact UTF-8 bytes in `payload`, and writes canonical
logical fields to `rule_payload`. The contract can preserve source names or
explicitly map them. Missing, null and empty values remain distinct. Original
documents and encoded projections are limited to 1 MiB. Invalid types,
duplicate keys and oversized integer tokens fail ingestion. The generation
binds the stream, declared clock, producer digests and contract ID.

This profile consumes original JSON bytes; an encoded archive alone cannot supply the projection.

## Plan and execute one detection

The host must finish ingestion, exclude writers and mutations, and attest
complete coverage for the selected tenant, source, clock and generation.
Retain that table through execution and recovery. The physical UUID alone
identifies the table and cannot establish the completeness of its contents.
The coverage interval uses an inclusive start and exclusive end in microseconds.

The request is a JSON object with four fields.

| Field | Required contents |
| --- | --- |
| `deployment` | Runner `DeploymentConfig` with tenant, stream, release, rule ID, compiler SHA-256 as 32 bytes, origin, cadence, allowed lateness and page limit. Use the digest of the built example executable when running this CLI. |
| `coverage` | The exact `stream` object from ingestion, contract ID from `contract-id`, database, physical UUID of `emergency_logs`, and `from_us`, `to_us` attested by the sealing host. |
| `from_us`, `to_us` | One interval on the deployment grid, fully inside the coverage including any rule-bundle history. |

```sh
"$hot" plan "$profile/contract.json" "$profile/emergency-sudoers.yml" request.json > plan.json
# Supply ANTALYA_URL, ANTALYA_TOKEN, ANTALYA_PRINCIPAL and ANTALYA_RECEIPT from the launcher.
"$hot" scan "$profile/contract.json" "$profile/emergency-sudoers.yml" request.json < plan.json
```

Keep the rule bundle, contract, original receipt, coverage and plan with the
task. Each invocation checks the running compiler. A scan requires an exact
match with the retained plan, rechecks engine/UUID/schema through the runner,
and decodes the completed result against its receipt and emission window.
The output includes the plan, matched occurrence IDs and completion evidence.
A successful scan can return an empty list. Reconcile occurrence IDs and rule
generations in the host before publishing results of a replay.

The CLI emits one JSON diagnostic on stderr on refusal. Exit 2 identifies a
rejected input or admission, including `coverage_incomplete`, `source_changed`,
`compiler_mismatch` and `rule_incompatible`. For an unavailable field, the
qualification report identifies the rule, field name and `field_unmapped`.
Exit 1 identifies an operational failure such as `source_check_failed`,
`execution_failed` or `completion_unconfirmed`. An uncertain attempt needs
reconciliation under its original receipt before retry.

## Embed and remove

Use `coverage.select(&contract)` to obtain the exact source manifest for host
admission. `Deployment::prepare_emergency_hot(&selected, interval)` returns
the qualification report and the deployment-bound query for the selected
stateless detection. A host can carry them through its existing LO authorization,
durable receipts, recovery and confirmed delivery. The CLI drives a single
finite execution. Crash recovery of in-flight attempts belongs to the LO host.

The profile lives in this directory. Its only build hooks are the
`emergency-hot` feature, example entry and the conditional module declaration
in `deployment.rs`. To retire a batch, first reconcile pending work and preserve
its original evidence. Release the dedicated table under its retention policy.

Run the offline and live cases from the root after building the example.

```sh
python3 "$profile/test_cli.py" -v
python3 ../antalya-rs/scripts/fixture.py --framed python3 "$profile/test_cli.py" -v
```
