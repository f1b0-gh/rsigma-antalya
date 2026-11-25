# Disposable pipeline query driver

`pipeline_query` prepares Sigma rules with a fixed evaluation time and executes
the generated SELECTs through the completion-verified runner. It is a fixture
helper, not a production command or authorization service.

Build with `cargo build --locked --manifest-path rsigma-antalya-runner/Cargo.toml
--example pipeline_query`. Standard input is one JSON object, at most 256 KiB:

```json
{"rules":"<Sigma YAML>","database":"pipeline_0123456789abcdef","as_of_unix_micros":1795600800000000}
```

The database must have the disposable prefix and a hexadecimal suffix. The
source view is `events`, with physical `event_id`, `timestamp` and JSON-text
`data` columns. Credentials come only from `ANTALYA_TEST_TOKEN`; the URL and
container identity come from the corresponding `ANTALYA_TEST_URL` and
`ANTALYA_TEST_CONTAINER` variables supplied by Antalya's disposable fixture.
The helper rejects endpoints outside that fixture profile.

Standard output contains the prepared rule IDs, generated SQL, completed rows
and elapsed query times. SQL and error causes go to stderr for diagnosis with
public fixture rules. Integers remain exact; nulls and nested contribution
records retain their types. Unsupported Arrow types and nonfinite floating
point values fail explicitly. A caller must impose an overall process deadline.

Run the focused tests with `cargo test --locked --manifest-path
rsigma-antalya-runner/Cargo.toml --example pipeline_query`.
