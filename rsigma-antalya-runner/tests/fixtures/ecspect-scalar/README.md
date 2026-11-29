# ECSpect scalar projection fixture

Four validated Python SDK publications have three distinct
`(tenant, producer, occurrence_id)` identities, including producer-local ID reuse
and one exact retransmission. `document.event.id` equals `occurrence_id`.
The retained identity profile explicitly selects scalar `user.id`, `user.name`
and `user.domain`. It normally describes tree references for these fields.
The SHA-256 of the canonical descriptor is in `schema-id.txt`. [SDK, PyArrow and artifact provenance](provenance.json)

Regenerate with the selected SDK on `PYTHONPATH` and its native/PyArrow
dependencies. Run `python3 generate.py --output NEW_DIRECTORY` under an existing
owned parent. The generator checks SDK and Parquet round trips.

The ignored `real_ecspect_parquet_uses_the_native_descriptor` case requires
`RSIGMA_ECSPECT_FIXTURE` pointing to this directory and `RSIGMA_CLICKHOUSE_LOCAL`
pointing to an executable that accepts SQL on stdin and mounts the directory
read-only at `/fixture`. Related cases cover exact integers, microseconds,
deduplication, malformed times and substituted identities.
