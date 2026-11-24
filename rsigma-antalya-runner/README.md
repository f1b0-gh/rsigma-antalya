# RSigma Antalya runner

Version `0.1.0` of the Antalya execution adapter. It supports retained MergeTree
sources, explicit Iceberg snapshots, hot/cold overlap deduplication, scalar ECSpect
projections and correlation evidence.

The runner is maintained at the repository root in its own Cargo workspace.
Detect is not a dependency; any future Detect binding remains separate and
experimental. Callers own publication, retention, receiver policy and result
acceptance. The adapter has no private durable scheduler, journal or PostgreSQL
backend. Its LO/GNAP bindings preserve task and authorization ownership.

## Setup

First run `python3 scripts/upstream.py prepare` from the repository root.
The core crates then come from `../local/upstream/rsigma/crates`. The pinned Antalya and LO dependency sources
come from [`dependencies/`](dependencies/README.md); registry versions are pinned
by `Cargo.lock`. Use the root `rust-toolchain.toml` toolchain.

From the repository root, with no existing `rsigma-dependencies`, `antalya-rs` or
`lo-boundaries` sibling directories:

```sh
python3 rsigma-antalya-runner/scripts/source_bundle.py restore \
  --release rsigma-antalya-runner/dependencies --destination ../rsigma-dependencies
python3 - <<'PY'
from pathlib import Path
for name in ('antalya-rs', 'lo-boundaries'):
    destination = Path('..') / name
    if destination.exists() or destination.is_symlink():
        raise SystemExit(f'Destination already exists: {destination}')
for name in ('antalya-rs', 'lo-boundaries'):
    (Path('../rsigma-dependencies') / name).rename(Path('..') / name)
PY
cargo test --locked --manifest-path rsigma-antalya-runner/Cargo.toml --all-targets
```

The restore tool checks archive membership and file hashes before exposing a fresh
destination. `--release` is the tool's input-directory option; no GitHub release
is required. Do not replace existing sibling checkouts without reviewing their
contents. Add `--offline` to Cargo commands when the registry cache is populated.

## Checks

From the repository root:

```sh
cargo clippy --locked --manifest-path rsigma-antalya-runner/Cargo.toml \
  --all-targets --no-deps -- -D warnings
cargo fmt --manifest-path rsigma-antalya-runner/Cargo.toml \
  --package rsigma-antalya-runner --check
python3 rsigma-antalya-runner/scripts/check_adapter_boundary.py
python3 -m unittest discover -s rsigma-antalya-runner/scripts -p 'test_*.py'
```

Catalogue tests require `scripts/catalogue-test-requirements.lock`. Real-engine
checks require Docker and the pinned fixture images. Run these from the runner
directory:

```sh
python3 ../../antalya-rs/scripts/fixture.py \
  cargo test --locked --test live_antalya -- --ignored --test-threads=1
RSIGMA_ICEBERG_ECSPECT=1 python3 ../../antalya-rs/scripts/fixture.py \
  python3 scripts/iceberg_fixture.py \
  cargo test --locked --test hot_copy --test snapshot_plan \
    --test projected_iceberg -- --ignored --test-threads=1
```

The default test profile uses Linux x86_64, default TLS and Cargo dev/test builds.
These functional checks do not establish production capacity, distributed owner
fencing or compatibility with an arbitrary LO workspace. Keep run-specific
qualification evidence in `local/`, outside the maintained documentation.

## Optional data contract gate

Use `data::prepare_qualified` to check an explicit [data contract](../rsigma-data/README.md)
and host-supplied column metadata before preparing mapped Sigma rules. It returns
both the qualification report and prepared queries, or an incompatibility report
with no queries. This gate adds no network calls and does not replace source
binding, row validation or authorization. The existing preparation APIs remain
available. Build from the repository root so the sibling `rsigma-data` package is
present as well as the prepared upstream and restored dependency bundle.
