# registry-lifecycle-native

Registry lifecycle tests need a native client. The executable runs the selected operation against the supplied registry root and reports its result.

## State and failures

The harness selects the root and optional pin. Invalid fixture data or an unavailable revision fails the operation. Keep test state isolated from deployed registries.

[Entry point](src/main.rs)
