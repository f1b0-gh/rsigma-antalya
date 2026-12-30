# Rust crates in rsigma-antalya

## rsigma

Provides the Sigma command line for parsing, validating, linting and evaluating detection rules. The repository pins the upstream tree and applies the Antalya patch series.

Executable `rsigma`. [Upstream source and patches](../upstream.lock.json)

## rsigma-antalya-runner

Runs a bounded Sigma detection batch against Antalya and verifies completion. Supply the qualified catalogue and data inputs.

Library target `rsigma_antalya_runner`. [Manifest](../rsigma-antalya-runner/Cargo.toml) · [Library source](../rsigma-antalya-runner/src/lib.rs)

## rsigma-antalya-lo

Binds runner queries and source plans to retained Promise tasks and GNAP dispatch permits. This crate has a separate Cargo workspace and lockfile.

Library target `rsigma_antalya_lo`. [Manifest](../rsigma-antalya-lo/Cargo.toml) · [Library source](../rsigma-antalya-lo/src/lib.rs)

## rsigma-convert

Converts Sigma rules into backend-native queries. Select the target backend before converting a rule. The repository pins the upstream tree and applies the Antalya patch series.

Library target `rsigma_convert`. [Upstream source and patches](../upstream.lock.json)

## rsigma-data

Defines typed event contracts and validates the data used to qualify Sigma rules. Use the registry or the data CLI for the selected contract.

Library target `rsigma_data`. Executable `rsigma-data`. [Manifest](../rsigma-data/Cargo.toml) · [Library source](../rsigma-data/src/lib.rs) · [Command source](../rsigma-data/src/main.rs)

## rsigma-eval

Compiles and evaluates Sigma detection and correlation rules against events. Use the correlation engine for rules spanning multiple events. The repository pins the upstream tree and applies the Antalya patch series.

Library target `rsigma_eval`. [Upstream source and patches](../upstream.lock.json)

## rsigma-ir

Defines the intermediate representation shared by the Sigma evaluator and converters. Use the shared representation to keep both paths consistent. The repository pins the upstream tree and applies the Antalya patch series.

Library target `rsigma_ir`. [Upstream source and patches](../upstream.lock.json)

## rsigma-mcp

Exposes the rsigma toolchain as MCP tools and resources. Use the standard-I/O server entry point for an MCP client. The repository pins the upstream tree and applies the Antalya patch series.

Library target `rsigma_mcp`. [Upstream source and patches](../upstream.lock.json)

## rsigma-parser

Parses Sigma detections, correlations and filters into typed syntax trees with diagnostics. The repository pins the upstream tree and applies the Antalya patch series.

Library target `rsigma_parser`. [Upstream source and patches](../upstream.lock.json)

## rsigma-runtime

Runs streaming Sigma processing with event sources, sinks and alert handling. Configure sources and sinks for the stream under evaluation. The repository pins the upstream tree and applies the Antalya patch series.

Library target `rsigma_runtime`. [Upstream source and patches](../upstream.lock.json)

## rstix

Represents STIX 2.1 identifiers, objects and patterns in Rust. Use it when a consumer exchanges typed threat-intelligence data. The repository pins the upstream tree and applies the Antalya patch series.

Library target `rstix`. [Upstream source and patches](../upstream.lock.json)
