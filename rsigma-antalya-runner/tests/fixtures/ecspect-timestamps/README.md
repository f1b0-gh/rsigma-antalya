# Retained SDK timestamp fixtures

The original ECSpect SDK encoded these publications with `timestamp_ns` layouts.
`provenance.json` pins the SDK source, native library and PyArrow versions.
The generator casts nested Arrow timestamps to Int64 before SDK decoding, so
Python datetime conversion cannot discard nanoseconds.

`fields/` retains exact scalar/list timestamp strings, including missing/null
values, offsets, lowercase separators, Gregorian leap dates and the signed
Int64 nanosecond endpoints. `clock/` uses a wrapper for the event clock; its
separate precision fixture contains SDK-valid values that must be refused by
the runner's microsecond clock contract. `nested/` covers variant arms and
scalar/list wrappers. `wrong-scale.parquet` contains only absent/null fields
with a deliberately wrong microsecond physical type. Fourteen controls have
SDK-rejected dates, precision, offsets or inconsistent companions.

Native Iceberg export of these wrappers is refused by the retained SDK;
these fixtures qualify Parquet and retained hot sources. String layouts remain
the portable Iceberg representation.

Generate into a new directory with the explicitly selected original SDK:

```sh
PYTHONPATH=/path/to/original/sdk/python/python /path/to/venv/bin/python \
  rsigma-antalya-runner/tests/fixtures/ecspect-timestamps/generate.py \
  --base rsigma-antalya-runner/tests/fixtures/ecspect-scalar/descriptor.json \
  --output /tmp/new-timestamp-fixture
```
