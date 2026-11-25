# Retained ECSpect positional tuples

Six publications and an appended occurrence encoded and decoded by the retained `ecspect.parquet.v1`
Python SDK, then round-tripped through PyArrow/Parquet and admitted again by
its Rust validator. All eighteen Python source hashes match the existing
scalar/array fixtures. The native extension was rebuilt from retained SDK
sources; its identity is recorded separately in `provenance.json`.

The descriptor contains fixed positional slots, an optional homogeneous tail,
a short tuple with unused physical slots, an empty tuple and tuples nested in
lists. Cases preserve absent/null values, nullable positions, nested nulls,
empty lists, Unicode and the signed 64-bit upper boundary. `contract.json`
selects fixed logical tuple lengths independently of physical slot capacity.

Run `generate.py --output NEW_DIRECTORY` with the explicitly selected SDK and
PyArrow installed. The generator refuses an existing destination. The canonical
RSigma contract is maintained separately from the SDK-generated files.

`append.parquet` carries event 2 from `new-producer`, with unchanged logical
content. It exercises snapshot changes and producer-scoped occurrence identity.
