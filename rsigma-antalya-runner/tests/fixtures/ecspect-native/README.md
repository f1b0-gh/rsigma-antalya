# Native ECSpect fixtures

The native Rust SDK admits, writes and reads four base events, an appended
occurrence and three separate `representations/` events. Cases cover presence,
variants, exact numeric tokens, structural object arrays, opaque JSON, dictionary
trees, dates and geographic representations. `1e400` tests lexical reconstruction
outside the evaluator's finite-number domain. Validate the original immutable
files with the SDK and bind the pinned reader schema and host metadata.
[SDK source hashes](sdk-sources.json) · [Base provenance](provenance.json) ·
[Representation provenance](representations/provenance.json)

Engine tests compare decoded payloads with SDK readback and rule matches and
contributions with Rust evaluation. Canonical projections cover tagged, JSON-text
and flat contracts, source restoration and recovered hot-copy rows. Iceberg
tests read the original and appended Parquet files across two snapshots with and
without hot overlap. The source scans use microseconds, the Rust oracle seconds.

The opaque JSON field includes recursive arrays with missing/null/empty values,
nullable scalar/object members and optional properties. The recursive contract
tests indexed matrices and quantified rules. The variant contract tests the same
values as an unambiguous union of positional tuples. [Recursive rules](recursive-rules.yml) ·
[Recursive contract](recursive-contract.json) · [Variant contract](variant-contract.json)

To regenerate, use a checkout matching `sdk-sources.json`. Copy the selected
`generate.rs` into `crates/ecspect-sdk-core/examples/rsigma_native_fixture.rs`.
Set `ECSPECT_TEST_RUN` to an existing temporary directory and
`RSIGMA_NATIVE_FIXTURE_OUTPUT` to a new directory, then run in the SDK checkout.

```sh
cargo run --offline --locked -p ecspect-sdk-core --features analytics --example rsigma_native_fixture
```

Mount this directory at `/fixture-native` for `RSIGMA_CLICKHOUSE_LOCAL`. Run
the runner's `rule_support_engine` target with `ecspect_native` or
`native_recursive` and `--include-ignored`. For Iceberg, enable
`RSIGMA_ICEBERG_ECSPECT_NATIVE=1` and select the individual `qualified_native_`
cases. [Fixture launcher](../../../README.md#checks)
