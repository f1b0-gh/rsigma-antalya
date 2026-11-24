# RSigma for Antalya

Our integration of [RSigma](https://github.com/timescale/rsigma) with
[Altinity Antalya](https://docs.altinity.com/altinityantalya/): convert Sigma rules
to ClickHouse SQL and execute them against retained MergeTree data or explicit
Iceberg snapshots.

This repository maintains our integration code and upstream patches. The RSigma
parser, evaluator and CLI are reconstructed from a pinned upstream commit under
ignored `local/`; their complete source tree is not copied into this repository.
Development happens at [f1b0-gh/rsigma-antalya](https://github.com/f1b0-gh/rsigma-antalya)
through regular code updates, without GitHub releases or prebuilt binaries.

## What is here

| Path | Purpose |
| --- | --- |
| `rsigma-data/` | Typed event contracts, field mapping and rule applicability diagnostics |
| `rsigma-antalya-runner/` | Execution adapter: bounded queries, snapshot selection, hot/cold deduplication and correlation evidence |
| `patches/rsigma/` | ClickHouse backend, conversion hooks, CLI/MCP registration and regression tests |
| `upstream.lock.json` | Exact upstream commit, patch hashes and reconstructed source-tree identity |
| `scripts/upstream.py` | Prepare pinned sources and export changes from a Jujutsu checkout |
| `scripts/clickhouse-corpus/` | Corrected synthetic SQL corpus and engine regressions |
| `tests/sigma-execution/` | Independent expected-result fixtures for Sigma and Sigma Correlation, evaluated in Rust and Antalya |
| `tests/wasm-smoke/` | Parser/evaluator portability test, executed in Wasmtime |
| `docs/` | Our backend reference and upstream maintenance workflow |
| `skills/rust-skills/` | Portable Rust guidance copied from LO, with source hashes and license |
| `local/` | Ignored upstream checkouts, plans, history and test-run evidence |

The runner's source package version is `0.1.0`. It is part of the maintained
integration. Detect is not a dependency; any future Detect binding remains
separate and experimental. Callers own authorization, scheduling, publication,
retention and result acceptance.

Iceberg execution requires Antalya and the runner's explicit snapshot/source
contract. The WASM fixture proves that rule parsing and evaluation run in a
JavaScript-free host; it is not yet a WASI component for `lo-executor`.

## Prepare and build

Install Git, Python 3.10+, Jujutsu (CI uses `0.47.1`) and rustup. The Rust toolchain
is pinned in `rust-toolchain.toml`.

```sh
jj git clone https://github.com/f1b0-gh/rsigma-antalya.git
cd rsigma-antalya
python3 scripts/upstream.py prepare
cargo build --locked --manifest-path local/upstream/rsigma/Cargo.toml -p rsigma
```

Preparation downloads the pinned upstream commit, checks patch hashes, applies
the patches and verifies the resulting Git tree. Re-running it validates an
existing checkout; it refuses to overwrite local changes or a different pin.
A first build also downloads Cargo dependencies.

Convert a directory of Sigma rules:

```sh
cargo run --locked --manifest-path local/upstream/rsigma/Cargo.toml -p rsigma -- \
  backend convert /path/to/rules -t clickhouse
```

See the [backend reference](docs/clickhouse.md) for JSON fields, correlation
windows, Iceberg table options and semantic limits. To execute queries, follow
the [runner setup](rsigma-antalya-runner/README.md), including its pinned Antalya
and LO dependency bundle.

Check a source contract and project raw events with [rsigma-data](rsigma-data/README.md).
The opt-in runner API refuses incompatible contracts before preparing queries.

See [qualified rule support and limits](docs/rule-support.md) for the execution
matrix, storage requirements and explicit refusals.

## Tests

```sh
python3 -m unittest discover -s tests -p 'test_*.py'
python3 -m unittest discover -s scripts/clickhouse-corpus -p 'test_export.py'
cargo test --locked --manifest-path local/upstream/rsigma/Cargo.toml \
  -p rsigma-convert -p rsigma-parser -p rsigma-eval
```

The [Sigma execution matrix](tests/sigma-execution/README.md) checks detection
and correlation results in flat columns, native JSON and JSON-text String columns, and reports unsupported
combinations separately from successful execution.

Maintained Rust code, tests and examples propagate typed errors and preserve
underlying causes. Clippy rejects panicking `unwrap` and `expect` calls. This
policy covers our upstream additions; unchanged upstream code is outside its scope.

[Runner checks](rsigma-antalya-runner/README.md#checks) cover adapter behavior.
[Corpus engine tests](scripts/clickhouse-corpus/README.md#tests) and the ClickHouse
CI job execute SQL against the pinned Antalya image. Live runner/Iceberg checks
require the fixture services described in the runner README; ordinary unit tests
do not establish production performance.

The WASM test is kept with the tests and built separately:

```sh
rustup target add wasm32-unknown-unknown
cargo build --locked --release --target wasm32-unknown-unknown \
  --manifest-path tests/wasm-smoke/Cargo.toml
wasmtime run --invoke run_selftest \
  tests/wasm-smoke/target/wasm32-unknown-unknown/release/rsigma_wasm_smoke.wasm
```

## Working with upstream

Edit the generated upstream checkout with Jujutsu, export the reviewed delta,
and commit the patch with its lock file. See [upstream maintenance](docs/upstream.md)
for the rebase and validation steps. Upgrades are deliberate: fetching upstream
alone does not change the pin. Generic converter changes and the backend can be
proposed upstream later; the Antalya/LO execution adapter stays here.

Keep maintained documentation about the current checkout. Plans, previous versions,
reports and local evidence belong in ignored `local/`.
Remove obsolete experiments, generated checkouts and build caches once their
changes are exported and useful verification evidence is retained.

## License

MIT; see [LICENSE](LICENSE). Upstream RSigma retains its own attribution and
license in the reconstructed checkout. Bundled dependencies retain their licenses.
