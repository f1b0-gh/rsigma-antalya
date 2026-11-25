# ECSpect nested fixture

Six SDK-validated publications cover missing/null/empty objects, nullable object
list members, absent/null properties, booleans, UInt64 maximum and negative zero.
`provenance.json` retains SDK/native hashes and successful SDK/Parquet round-trips.
Tests compare the SQL tagged payload with `Contract::native_row` and execute
`rules.yml` against both Antalya and the independent Rust evaluator.

Regenerate with an explicitly selected ECSpect SDK, PyArrow and Pydantic:
`python3 generate.py --output NEW_DIRECTORY`. Existing outputs are never replaced.
Ordinary tests consume the retained Parquet without a Python SDK dependency.
