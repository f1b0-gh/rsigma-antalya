# ECSpect scalar presence fixture

Six SDK publications yield `optional.name` states `0, 0, 0, 1, 2, 2` for an
absent parent, null parent, empty object, null name, empty name and `alice`.
Each row retains UInt64 maximum in decimal storage and Float64 negative zero.
[Original publications](events.json) · [SDK and file hashes](provenance.json)

Run `python3 generate.py --output NEW_DIRECTORY` using the selected SDK and PyArrow.
