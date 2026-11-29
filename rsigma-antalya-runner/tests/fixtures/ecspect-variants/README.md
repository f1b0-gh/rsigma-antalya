# Retained ECSpect variants

The original SDK publications cover absence/null, strings, booleans, exact
integers, floats including negative zero, objects, lists, tuples and scalar/list
cardinality. `append.parquet` repeats publication 7 under a different producer.
The canonical contract probes original values before selecting an arm.
`[null,"x"]` is ambiguous between its nullable string array and positional tuple.
Other controls cover malformed tags, inactive payloads, sidecars, physical type
drift and colliding dictionary keys. [SDK and file hashes](provenance.json)

Run `ecspect_variants` for descriptor and Rust checks. Ignored `rule_support_engine`
cases with the `ecspect_variants` filter require read-only `/fixture-variants` and
`/fixture-maps` mounts. For the two-snapshot hot-overlap case enable
`RSIGMA_ICEBERG_ECSPECT_VARIANTS=1` and filter `qualified_variants_survive_`.

Regenerate with `python3 generate.py --output NEW_DIRECTORY` using the recorded
SDK and PyArrow. The generator checks SDK decoding before and after Parquet
round trips.
