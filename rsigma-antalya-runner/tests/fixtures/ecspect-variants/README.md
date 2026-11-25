# Retained ECSpect variants

Original SDK publications cover missing/null values, strings, booleans, signed
and unsigned integers, Float64 (including negative zero), objects, lists,
positional tuples and scalar/list cardinality. `provenance.json` identifies the
SDK sources, native extension, PyArrow and Parquet hashes. `append.parquet`
repeats publication 7 under a different producer, creating a distinct occurrence.

The canonical contracts probe original values before selecting a union arm.
In particular, `[null,"x"]` is ambiguous between the test's nullable string
array and positional tuple, even though the SDK selected one storage arm.
The tests also reject malformed tags, inactive payloads, inconsistent sidecars,
physical type drift and dictionary key collisions.

Run the `ecspect_variants` default test target for descriptor and Rust rule
oracles. The ignored `rule_support_engine::ecspect_variants` tests require the
pinned engine and read-only fixture mounts at `/fixture-variants` and
`/fixture-maps`. For snapshot, restoration and hot/cold overlap qualification,
run the Iceberg fixture with `RSIGMA_ICEBERG_ECSPECT_VARIANTS=1` and the
`qualified_variants_survive_` test filter.

To regenerate, select the original SDK recorded in provenance and run
`generate.py --output NEW_DIRECTORY` using its Python environment with PyArrow.
The generator checks SDK decoding before and after each Parquet roundtrip.
