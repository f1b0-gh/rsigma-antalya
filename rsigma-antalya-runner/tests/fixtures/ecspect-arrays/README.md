# ECSpect scalar-array fixture

Eight SDK-validated publications cover absent/null parents and fields, empty
arrays, null/duplicate/string elements, UInt64 maximum and Float64 negative zero.
`provenance.json` records exact SDK/native hashes and successful SDK/Parquet
round-trips. `rules.yml` and `contract.json` drive the differential SQL tests;
the Rust oracle reads `events.json`, independent of the physical representation.

Regenerate with the selected ECSpect SDK, PyArrow and Pydantic installed:
`python3 generate.py --output NEW_DIRECTORY`. Generation refuses an existing
output directory. Ordinary tests use the retained Parquet and need no Python SDK.
