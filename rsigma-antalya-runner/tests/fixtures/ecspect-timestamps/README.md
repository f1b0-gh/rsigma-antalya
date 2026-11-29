# Retained SDK timestamp fixtures

The Python SDK's `timestamp_ns` layout preserves the original input string and
nanosecond companion. Generation casts nested Arrow timestamps to Int64 before
SDK decoding to preserve nanoseconds. [SDK and library provenance](provenance.json)

| Fixture | Cases |
| --- | --- |
| `fields/` | Scalar/list timestamps, missing/null values, offsets, lowercase separators, Gregorian leap dates and Int64 nanosecond endpoints. |
| `clock/` | Wrapped event clocks, including SDK-valid precision the runner must refuse for microsecond event time. |
| `nested/` and `fields/wrong-scale.parquet` | Variant and cardinality wrappers, and absent/null fields with the wrong physical scale. |

Fourteen negative controls cover invalid dates, precision, offsets or inconsistent
companions. The retained SDK refuses native Iceberg export for these wrappers.
Use the string timestamp layout on Iceberg.

Regenerate from the repository root using the original SDK and a new output path.

```sh
PYTHONPATH=/path/to/original/sdk/python/python /path/to/venv/bin/python \
  rsigma-antalya-runner/tests/fixtures/ecspect-timestamps/generate.py \
  --base rsigma-antalya-runner/tests/fixtures/ecspect-scalar/descriptor.json \
  --output /tmp/new-timestamp-fixture
```
