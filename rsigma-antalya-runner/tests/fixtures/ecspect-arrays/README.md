# ECSpect scalar-array fixture

Eight SDK publications cover absent/null parents and fields, empty arrays,
null and duplicate elements, UInt64 maximum and Float64 negative zero.
The Rust oracle reads `events.json` and compares its rules with the Parquet SQL
result. [Rules](rules.yml) · [Contract](contract.json) · [SDK and file hashes](provenance.json)

Run `python3 generate.py --output NEW_DIRECTORY` with the recorded ECSpect SDK,
PyArrow and Pydantic to regenerate. Tests read the retained Parquet files.
