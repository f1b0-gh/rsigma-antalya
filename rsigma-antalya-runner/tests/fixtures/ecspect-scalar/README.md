# ECSpect scalar projection fixture

`native.parquet` was encoded and decoded by the ECSpect Python SDK using its
native validator and PyArrow 26.0.1. `descriptor.json` contains the exact canonical
descriptor bytes; their SHA-256 equals `schema-id.txt`. `provenance.json` records
the artifacts, native binary and Python source fingerprints. This is qualification
of that explicit SDK combination, not source-to-binary equivalence for today's
whole ECSpect checkout.

The retained identity profile is used with an **explicit scalar layout** for
`user.id`, `user.name` and `user.domain`. Its default tree-reference layout is
not reinterpreted as strings. Four validated publications cover three distinct
`(tenant, producer, occurrence_id)` identities and one repeated publication.
ECSpect requires `document.event.id == occurrence_id`; equal producer-local IDs
from different producers remain distinct in RSigma's flat event identity.

To regenerate into a new owned directory with a reviewed ECSpect SDK available
on `PYTHONPATH`, run `generate.py --output /tmp/rsigma/<run>/regenerated` using
the Python environment containing that SDK's dependencies. The generator reads
the retained profile, validates each publication, verifies SDK and Parquet
round trips, and refuses to replace an existing directory. With the recorded
native/Python/PyArrow inputs, all three artifact files reproduced byte-for-byte.

The ignored `real_ecspect_parquet_uses_the_native_descriptor` Rust test expects
`RSIGMA_ECSPECT_FIXTURE` to name this directory and `RSIGMA_CLICKHOUSE_LOCAL` to
name an executable accepting SQL on stdin. That executable must mount this
directory read-only at `/fixture`. The engine workflow supplies the wrapper and
pinned Antalya image. The other ignored projection cases exercise exact UInt64,
microsecond bounds, source deduplication and Sigma evaluation, and reject malformed
times and substituted identities. No Iceberg REST catalogue or LO task host is
started by these tests.
