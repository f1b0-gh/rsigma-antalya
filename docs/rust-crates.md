# Rust crates in rsigma-antalya

## iceberg-wildcard

Builds and checks a wildcard index sidecar for Iceberg qualification. Use the executable with the snapshot being tested.

Executable `iceberg-wildcard`. [Manifest](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/experimental/iceberg-wildcard/Cargo.toml) · [Command source](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/experimental/iceberg-wildcard/src/main.rs)

## rsigma

Provides the Sigma command line for parsing, validating, linting and evaluating detection rules. The repository pins the upstream tree and applies its Antalya patch.

Executable `rsigma`. [Upstream source and patch](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/upstream.lock.json)

## rsigma-antalya-runner

Runs a bounded Sigma detection batch against Antalya and verifies completion. Supply the qualified catalogue and data inputs.

Library target `rsigma_antalya_runner`. [Manifest](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/rsigma-antalya-runner/Cargo.toml) · [Library source](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/rsigma-antalya-runner/src/lib.rs)

## rsigma-convert

Converts Sigma rules into backend-native queries. Select the target backend before converting a rule. The repository pins the upstream tree and applies its Antalya patch.

Library target `rsigma_convert`. [Upstream source and patch](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/upstream.lock.json)

## rsigma-data

Defines typed event contracts and validates the data used to qualify Sigma rules. Use the registry or the data CLI for the selected contract.

Library target `rsigma_data`. Executable `rsigma-data`. [Manifest](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/rsigma-data/Cargo.toml) · [Library source](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/rsigma-data/src/lib.rs) · [Command source](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/rsigma-data/src/main.rs)

## rsigma-eval

Compiles and evaluates Sigma detection and correlation rules against events. Use the correlation engine for rules spanning multiple events. The repository pins the upstream tree and applies its Antalya patch.

Library target `rsigma_eval`. [Upstream source and patch](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/upstream.lock.json)

## rsigma-ir

Defines the intermediate representation shared by the Sigma evaluator and converters. Use the shared representation to keep both paths consistent. The repository pins the upstream tree and applies its Antalya patch.

Library target `rsigma_ir`. [Upstream source and patch](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/upstream.lock.json)

## rsigma-mcp

Exposes the rsigma toolchain as MCP tools and resources. Use the standard-I/O server entry point for an MCP client. The repository pins the upstream tree and applies its Antalya patch.

Library target `rsigma_mcp`. [Upstream source and patch](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/upstream.lock.json)

## rsigma-parser

Parses Sigma detections, correlations and filters into typed syntax trees with diagnostics. The repository pins the upstream tree and applies its Antalya patch.

Library target `rsigma_parser`. [Upstream source and patch](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/upstream.lock.json)

## rsigma-runtime

Runs streaming Sigma processing with event sources, sinks and alert handling. Configure sources and sinks for the stream under evaluation. The repository pins the upstream tree and applies its Antalya patch.

Library target `rsigma_runtime`. [Upstream source and patch](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/upstream.lock.json)

## rstix

Represents STIX 2.1 identifiers, objects and patterns in Rust. Use it when a consumer exchanges typed threat-intelligence data. The repository pins the upstream tree and applies its Antalya patch.

Library target `rstix`. [Upstream source and patch](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/upstream.lock.json)

## slatedb-cleanup-observation

Reproduces a SlateDB writer-cleanup error observed through the engine log. Use the executable as a diagnostic fixture.

Executable `slatedb-cleanup-observation`. [Manifest](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/experimental/promise-recovery/slatedb-close/Cargo.toml) · [Command source](https://github.com/f1b0-gh/rsigma-antalya/blob/10b60365acdebc459e48e1b198f1011d3bdda4cd/experimental/promise-recovery/slatedb-close/src/main.rs)
