# Host-neutral WASM check

Prepare the pinned upstream tree with `python3 scripts/upstream.py prepare`.
With the repository's Rust toolchain, the `wasm32-unknown-unknown` target and
Wasmtime 50.0.2 installed, run from the repository root:

```sh
cargo clippy --locked --target wasm32-unknown-unknown \
  --manifest-path tests/wasm-smoke/Cargo.toml --no-deps -- -D warnings
cargo build --locked --release --target wasm32-unknown-unknown \
  --manifest-path tests/wasm-smoke/Cargo.toml
wasmtime run --invoke run_selftest \
  tests/wasm-smoke/target/wasm32-unknown-unknown/release/rsigma_wasm_smoke.wasm
```

The exported self-test exercises actual rule parsing, compilation and evaluation
without JavaScript imports. A nonzero exit is a failed check. If using a custom
`CARGO_TARGET_DIR`, use the corresponding artifact path for Wasmtime.
