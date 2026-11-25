# ECSpect dictionary fixture

This fixture qualifies the Python SDK’s `ecspect.parquet.v1` format, not the
replacement native Rust SDK layout.

Six SDK-validated publications cover dictionaries and mixed objects, absent/null
roots, missing keys, null entries, dynamic keys containing dots/slashes/tildes,
empty keys, nested arrays, UInt64 maximum and negative zero.
`provenance.json` records SDK/native hashes and SDK/Parquet round-trips.
`append.parquet` preserves SDK key requiredness when adding an Iceberg snapshot.

Tests compare SQL with `Contract::native_row` and the Rust rule evaluator.
The contract selects declared keys; validation of unrelated values remains the
host SDK publication gate.

Regenerate with an explicitly selected ECSpect SDK, PyArrow and Pydantic:
`python3 generate.py --output NEW_DIRECTORY`. Existing outputs are never replaced.
Ordinary tests consume retained Parquet without a Python SDK dependency.
