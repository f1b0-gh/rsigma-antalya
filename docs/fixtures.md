# Runner test fixtures

The links below point to the retained inputs, regeneration scripts and provenance for each fixture.

## ecspect-arrays

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-arrays)

Eight SDK publications cover absent/null parents and fields, empty arrays,
null and duplicate elements, UInt64 maximum and Float64 negative zero.
The Rust oracle reads `events.json` and compares its rules with the Parquet SQL
result. [Rules](../rsigma-antalya-runner/tests/fixtures/ecspect-arrays/rules.yml) · [Contract](../rsigma-antalya-runner/tests/fixtures/ecspect-arrays/contract.json) · [SDK and file hashes](../rsigma-antalya-runner/tests/fixtures/ecspect-arrays/provenance.json)

Run `python3 rsigma-antalya-runner/tests/fixtures/ecspect-arrays/generate.py --output NEW_DIRECTORY` with the recorded ECSpect SDK,
PyArrow and Pydantic to regenerate. Tests read the retained Parquet files.

## ecspect-maps

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-maps)

Six Python SDK `ecspect.parquet.v1` publications cover mixed objects and
dictionaries, absent/null roots, missing and empty keys, null entries, escaped
paths, nested arrays, UInt64 maximum and negative zero. `append.parquet`
preserves key requiredness for the later Iceberg snapshot. SQL results are
checked against `Contract::native_row` and Rust evaluation. The contract selects
declared keys. The host validates the complete SDK publication.

Run `python3 rsigma-antalya-runner/tests/fixtures/ecspect-maps/generate.py --output NEW_DIRECTORY` using the selected ECSpect SDK,
PyArrow and Pydantic. [SDK and file hashes](../rsigma-antalya-runner/tests/fixtures/ecspect-maps/provenance.json)

## ecspect-native

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-native)

The native Rust SDK admits, writes and reads four base events, an appended
occurrence and three separate `representations/` events. Cases cover presence,
variants, exact numeric tokens, structural object arrays, opaque JSON, dictionary
trees, dates and geographic representations. `1e400` tests lexical reconstruction
outside the evaluator's finite-number domain. Validate the original immutable
files with the SDK and bind the pinned reader schema and host metadata.
[SDK source hashes](../rsigma-antalya-runner/tests/fixtures/ecspect-native/sdk-sources.json) · [Base provenance](../rsigma-antalya-runner/tests/fixtures/ecspect-native/provenance.json) ·
[Representation provenance](../rsigma-antalya-runner/tests/fixtures/ecspect-native/representations/provenance.json)

Engine tests compare decoded payloads with SDK readback and rule matches and
contributions with Rust evaluation. Canonical projections cover tagged, JSON-text
and flat contracts, source restoration and recovered hot-copy rows. Iceberg
tests read the original and appended Parquet files across two snapshots with and
without hot overlap. The source scans use microseconds, the Rust oracle seconds.

The opaque JSON field includes recursive arrays with missing/null/empty values,
nullable scalar/object members and optional properties. The recursive contract
tests indexed matrices and quantified rules. The variant contract tests the same
values as an unambiguous union of positional tuples. [Recursive rules](../rsigma-antalya-runner/tests/fixtures/ecspect-native/recursive-rules.yml) ·
[Recursive contract](../rsigma-antalya-runner/tests/fixtures/ecspect-native/recursive-contract.json) · [Variant contract](../rsigma-antalya-runner/tests/fixtures/ecspect-native/variant-contract.json)

To regenerate, use a checkout matching `sdk-sources.json`. Copy the selected
`generate.rs` into `crates/ecspect-sdk-core/examples/rsigma_native_fixture.rs`.
Set `ECSPECT_TEST_RUN` to an existing temporary directory and
`RSIGMA_NATIVE_FIXTURE_OUTPUT` to a new directory, then run in the SDK checkout.

```sh
cargo run --offline --locked -p ecspect-sdk-core --features analytics --example rsigma_native_fixture
```

Mount the fixture directory at `/fixture-native` for `RSIGMA_CLICKHOUSE_LOCAL`. Run
the runner's `rule_support_engine` target with `ecspect_native` or
`native_recursive` and `--include-ignored`. For Iceberg, enable
`RSIGMA_ICEBERG_ECSPECT_NATIVE=1` and select the individual `qualified_native_`
cases. [Fixture launcher](runner.md#checks)

## ecspect-nested

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-nested)

Six publications cover missing/null/empty objects, nullable list members, absent
properties, booleans, UInt64 maximum and negative zero. The tests compare SQL's
tagged payload with `Contract::native_row` and run the rules against Antalya and
the Rust evaluator. [Rules](../rsigma-antalya-runner/tests/fixtures/ecspect-nested/rules.yml) · [SDK and file hashes](../rsigma-antalya-runner/tests/fixtures/ecspect-nested/provenance.json)

Run `python3 rsigma-antalya-runner/tests/fixtures/ecspect-nested/generate.py --output NEW_DIRECTORY` using the selected ECSpect SDK,
PyArrow and Pydantic. Tests consume the retained Parquet files.

## ecspect-scalar

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-scalar)

Four validated Python SDK publications have three distinct
`(tenant, producer, occurrence_id)` identities, including producer-local ID reuse
and one exact retransmission. `document.event.id` equals `occurrence_id`.
The retained identity profile explicitly selects scalar `user.id`, `user.name`
and `user.domain`. It normally describes tree references for these fields.
The SHA-256 of the canonical descriptor is in `schema-id.txt`. [SDK, PyArrow and artifact provenance](../rsigma-antalya-runner/tests/fixtures/ecspect-scalar/provenance.json)

Regenerate with the selected SDK on `PYTHONPATH` and its native/PyArrow
dependencies. Run `python3 rsigma-antalya-runner/tests/fixtures/ecspect-scalar/generate.py --output NEW_DIRECTORY` under an existing
owned parent. The generator checks SDK and Parquet round trips.

The ignored `real_ecspect_parquet_uses_the_native_descriptor` case requires
`RSIGMA_ECSPECT_FIXTURE` pointing to the fixture directory and `RSIGMA_CLICKHOUSE_LOCAL`
pointing to an executable that accepts SQL on stdin and mounts the directory
read-only at `/fixture`. Related cases cover exact integers, microseconds,
deduplication, malformed times and substituted identities.

## ecspect-states

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-states)

Six SDK publications yield `optional.name` states `0, 0, 0, 1, 2, 2` for an
absent parent, null parent, empty object, null name, empty name and `alice`.
Each row retains UInt64 maximum in decimal storage and Float64 negative zero.
[Original publications](../rsigma-antalya-runner/tests/fixtures/ecspect-states/events.json) · [SDK and file hashes](../rsigma-antalya-runner/tests/fixtures/ecspect-states/provenance.json)

Run `python3 rsigma-antalya-runner/tests/fixtures/ecspect-states/generate.py --output NEW_DIRECTORY` using the selected SDK and PyArrow.

## ecspect-timestamps

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-timestamps)

The Python SDK's `timestamp_ns` layout preserves the original input string and
nanosecond companion. Generation casts nested Arrow timestamps to Int64 before
SDK decoding to preserve nanoseconds. [SDK and library provenance](../rsigma-antalya-runner/tests/fixtures/ecspect-timestamps/provenance.json)

| Fixture | Cases |
| --- | --- |
| `fields/` | Scalar/list timestamps, missing/null values, offsets, lowercase separators, Gregorian leap dates and Int64 nanosecond endpoints. |
| `clock/` | Wrapped event clocks, including SDK-valid precision the runner must refuse for microsecond event time. |
| `nested/` and `fields/wrong-scale.parquet` | Variant and cardinality wrappers, and absent/null fields with the wrong physical scale. |

Fourteen negative controls cover invalid dates, precision, offsets or inconsistent
companions. The retained SDK refuses native Iceberg export for these wrappers.
Use the string timestamp layout on Iceberg.

Regenerate from the repository root using the original SDK and a new output path.

```sh
PYTHONPATH=/path/to/original/sdk/python/python /path/to/venv/bin/python \
  rsigma-antalya-runner/tests/fixtures/ecspect-timestamps/generate.py \
  --base rsigma-antalya-runner/tests/fixtures/ecspect-scalar/descriptor.json \
  --output /tmp/new-timestamp-fixture
```

## ecspect-trees

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-trees)

The Python SDK's `ecspect.parquet.v1` tree fixtures include absent/null values,
empty containers, heterogeneous elements, escaped keys, UInt64 maximum and
negative zero. `unpooled/` stores one tree directly. `pooled/` shares a fragment
pool across three locations, including scalar/list wrappers. The appended row
keeps the same logical event under another producer. [SDK and file hashes](../rsigma-antalya-runner/tests/fixtures/ecspect-trees/provenance.json)

Controls include accepted sparse/reordered node IDs and rejected mutations,
including reused, out-of-range or unused fragments, wrong pointers and conflicting
sidecars. SDK-valid depth-64 trees decode at their logical depth, but exceed
the canonical whole-document depth limit.

Regenerate from the repository root with the recorded SDK and a new output path.

```sh
PYTHONPATH=/path/to/original/sdk/python/python /path/to/venv/bin/python \
  rsigma-antalya-runner/tests/fixtures/ecspect-trees/generate.py \
  --output /tmp/new-tree-fixture
```

## ecspect-tuples

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-tuples)

Six `ecspect.parquet.v1` publications cover fixed slots, an optional homogeneous
tail, unused physical slots, empty tuples, tuples nested in lists, nulls,
Unicode and Int64 maximum. The canonical contract selects exact tuple lengths.
The appended row repeats event 2 under a different producer. [Contract](../rsigma-antalya-runner/tests/fixtures/ecspect-tuples/contract.json) ·
[SDK, validator and file hashes](../rsigma-antalya-runner/tests/fixtures/ecspect-tuples/provenance.json)

Regenerate with `python3 rsigma-antalya-runner/tests/fixtures/ecspect-tuples/generate.py --output NEW_DIRECTORY` using the recorded
SDK and PyArrow. To check the wide-descriptor refusal on Linux, from the runner
directory use `cargo test --test ecspect_tuples --no-run`, then
`python3 scripts/check_projection_budget.py --test-binary /path/to/test-binary`.
The child process has a 256 MiB address-space limit.

## ecspect-variants

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/ecspect-variants)

The original SDK publications cover absence/null, strings, booleans, exact
integers, floats including negative zero, objects, lists, tuples and scalar/list
cardinality. `append.parquet` repeats publication 7 under a different producer.
The canonical contract probes original values before selecting an arm.
`[null,"x"]` is ambiguous between its nullable string array and positional tuple.
Other controls cover malformed tags, inactive payloads, sidecars, physical type
drift and colliding dictionary keys. [SDK and file hashes](../rsigma-antalya-runner/tests/fixtures/ecspect-variants/provenance.json)

Run `ecspect_variants` for descriptor and Rust checks. Ignored `rule_support_engine`
cases with the `ecspect_variants` filter require read-only `/fixture-variants` and
`/fixture-maps` mounts. For the two-snapshot hot-overlap case enable
`RSIGMA_ICEBERG_ECSPECT_VARIANTS=1` and filter `qualified_variants_survive_`.

Regenerate with `python3 rsigma-antalya-runner/tests/fixtures/ecspect-variants/generate.py --output NEW_DIRECTORY` using the recorded
SDK and PyArrow. The generator checks SDK decoding before and after Parquet
round trips.

## snapshot-tls

[Fixture directory](../rsigma-antalya-runner/tests/fixtures/snapshot-tls)

The [snapshot dispatch test](../rsigma-antalya-runner/tests/snapshot_plan/dispatch.rs)
uses `lo_https::explicit_roots` and `lo_https::server_config`. It trusts only
the bundled P-384 CA and verifies the server name `localhost`. The receiver
checks TLS 1.3, `X25519MLKEM768` and HTTP/1.1 before recording request bytes
and returning synthetic catalogue responses. GNAP rejects a configuration
that also offers standalone X25519 or re-enables retired signature schemes.

The P-384 test certificate, CA and public test key come from the LO GNAP
client fixtures at `714abfa00e57`, the revision in the adapter lockfile.
Use a separately provisioned CA and identity for deployment.
