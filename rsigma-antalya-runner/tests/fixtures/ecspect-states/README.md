# ECSpect scalar presence fixture

Six publications encoded and decoded by the selected ECSpect SDK, then written
and read through Parquet. The optional object's states are: absent, null, empty
object, null name, empty name and `alice`. Selecting `optional.name` yields
states `0, 0, 0, 1, 2, 2`. Every row also retains UInt64::MAX in decimal storage
and Float64 negative zero. `events.json` contains the original publications.

`provenance.json` records descriptor, data, SDK source and native-module hashes.
Regeneration requires an explicitly selected SDK and PyArrow; use
`generate.py --output NEW_DIRECTORY`. It creates only local synthetic files.
