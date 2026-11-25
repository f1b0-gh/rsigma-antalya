# Retained SDK typed-tree fixture

The original ECSpect Python SDK generated these `ecspect.parquet.v1` rows.
`provenance.json` pins its source hashes, native library and PyArrow version.
The generator validates SDK encode/decode and Parquet roundtrips.

`unpooled/` stores one typed-tree location directly. `pooled/` has three logical
locations sharing a fragment pool, including scalar/list object wrappers.
Values cover absence, null, empty containers, heterogeneous nested values,
escaped keys, UInt64::MAX and negative zero. The appended row changes producer
identity while retaining the logical event.

`controls/` contains two accepted reordered/sparse-ID trees and fourteen
SDK-rejected mutations. Pool controls cover reused/out-of-range references,
unused fragments, wrong original pointers and contradictory sidecars.
`depth-*` contains SDK-valid depth-64 values: retained decoding admits their
logical depth, but the separate canonical whole-document depth budget refuses
projection. These are expected resource refusals.

Generate into a new directory using the explicitly selected original SDK:

```sh
PYTHONPATH=/path/to/original/sdk/python/python /path/to/venv/bin/python \
  rsigma-antalya-runner/tests/fixtures/ecspect-trees/generate.py \
  --output /tmp/new-tree-fixture
```
