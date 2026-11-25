# Native ECSpect fixtures

Seven base rows and one appended row written and read by the Rust SDK cover
presence, scalar/array
variants, exact number tokens, structural object arrays, opaque JSON,
dictionary trees, date alternatives and geographic representations. The base
opaque JSON field also contains recursive arrays: missing, null and empty outer
values, null inner arrays, nullable scalar/object members and optional properties.
`sdk-sources.json` identifies the source snapshot taken from `ecspect-next`;
each `provenance.json` records retained fixture hashes. No SDK is needed to run
the tests against these Parquet files.

The decoder tests compare SQL output with SDK readback, including lexical
numbers. Nine detection cases and three count-correlation cases also compare
SQL with the upstream Rust oracle. Count cases distinguish one scalar value
from a collected array, which upstream excludes from scalar distinct counts.
The `representations/` rows include `1e400`: reconstruction preserves that token,
but this does not qualify it for the evaluator's finite JSON-number domain.

The host must validate original immutable files and bind their physical schema.
`columns.json` records the pinned reader's schema plus explicit test host metadata.
Source-manifest and hot-copy plan tests exercise detached restoration and exact
schema rebinding. Canonical projection reproduces the four base events, including
literal dictionary aliases and numeric/cardinality variants. Detection and count
queries execute after manifest restoration for tagged, JSON-text and flat
contracts. Recovered hot-copy tests compare all four canonical rows and metadata,
including empty-window copying and release. Iceberg tests import `native.parquet`
and `append.parquet` unchanged, then compare eight rules with the Rust oracle
on both snapshots, with and without hot overlap. The oracle clock uses seconds;
source scan windows use microseconds.

`recursive-contract.json` and `recursive-rules.yml` separately qualify indexed
matrices, quantified object members, field absence and event counts. The original
SDK admits, writes and reads these values inside its declared opaque JSON field.
Both JSON-text and tagged projections compare complete payloads and rule outputs
with the originals after source restoration. Four rules execute on both Iceberg
snapshots with and without hot overlap; the appended event raises the count from
one to two exactly once. `variant-contract.json` qualifies those same values as
an unambiguous union of empty and populated positional tuples. It reuses the
recursive rules and their independently asserted expected identities/counts.
Both JSON-text and tagged payloads are checked against the original Parquet;
the two-snapshot Iceberg/restoration/overlap scenario uses tagged payloads.
This does not claim a new native typed-list or variant encoding.

To regenerate, use an isolated checkout matching `sdk-sources.json`. Copy the
chosen `generate.rs` into `crates/ecspect-sdk-core/examples/rsigma_native_fixture.rs`.
Set `ECSPECT_TEST_RUN` to an existing temporary directory and
`RSIGMA_NATIVE_FIXTURE_OUTPUT` to a new output directory, then run:

```sh
cargo run --offline --locked -p ecspect-sdk-core --features analytics --example rsigma_native_fixture
```

For engine tests, expose this directory as `/fixture-native` to the command in
`RSIGMA_CLICKHOUSE_LOCAL`, then run the runner's `rule_support_engine` target
with the `ecspect_native` filter and `--include-ignored`.

Use the `native_recursive` filter for recursive local-engine checks. With
`RSIGMA_ICEBERG_ECSPECT_NATIVE=1`, the `qualified_native_` filter in
`projected_iceberg` executes original, recursive-array and tuple/union snapshot scenarios.
