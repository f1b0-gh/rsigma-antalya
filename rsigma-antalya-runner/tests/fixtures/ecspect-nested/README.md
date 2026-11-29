# ECSpect nested fixture

Six publications cover missing/null/empty objects, nullable list members, absent
properties, booleans, UInt64 maximum and negative zero. The tests compare SQL's
tagged payload with `Contract::native_row` and run the rules against Antalya and
the Rust evaluator. [Rules](rules.yml) · [SDK and file hashes](provenance.json)

Run `python3 generate.py --output NEW_DIRECTORY` using the selected ECSpect SDK,
PyArrow and Pydantic. Tests consume the retained Parquet files.
