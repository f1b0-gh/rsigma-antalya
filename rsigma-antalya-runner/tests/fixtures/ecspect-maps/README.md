# ECSpect dictionary fixture

Six Python SDK `ecspect.parquet.v1` publications cover mixed objects and
dictionaries, absent/null roots, missing and empty keys, null entries, escaped
paths, nested arrays, UInt64 maximum and negative zero. `append.parquet`
preserves key requiredness for the later Iceberg snapshot. SQL results are
checked against `Contract::native_row` and Rust evaluation. The contract selects
declared keys. The host validates the complete SDK publication.

Run `python3 generate.py --output NEW_DIRECTORY` using the selected ECSpect SDK,
PyArrow and Pydantic. [SDK and file hashes](provenance.json)
