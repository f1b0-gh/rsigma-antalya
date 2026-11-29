# Disposable pipeline query driver

From the repository root, build or test `pipeline_query` with
`cargo build --locked --manifest-path rsigma-antalya-runner/Cargo.toml --example pipeline_query`
or the equivalent `cargo test` command. Supply one JSON object on stdin (256 KiB maximum).

```json
{"rules":"<Sigma YAML>","database":"pipeline_0123456789abcdef","as_of_unix_micros":1795600800000000}
```

The database suffix must contain 1–32 hexadecimal digits and evaluation time
must be nonnegative. The `events` view provides `event_id`, `timestamp` and
JSON-text `data`. The disposable Antalya fixture supplies `ANTALYA_TEST_TOKEN`,
`ANTALYA_TEST_URL` and `ANTALYA_TEST_CONTAINER`.

The driver emits rule IDs, SQL, verified rows and elapsed times on stdout.
Diagnostics and fixture SQL go to stderr. Nulls, integers and nested
contributions retain their types. Unsupported Arrow values and nonfinite floats
fail conversion. The caller supplies the overall process deadline.
