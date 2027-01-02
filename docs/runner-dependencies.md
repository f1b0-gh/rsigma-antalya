# Pinned build dependencies

## Public runner

Follow [runner setup](runner.md#setup) from the repository root. The
[upstream lock](../upstream.lock.json) pins the patched RSigma tree. The
[source bundle](../rsigma-antalya-runner/dependencies/manifest.json) supplies
`antalya-rs` 0.1.1. The restore tool checks the archive digest, file hashes,
modes and package inventory before exposing a fresh tree under
`local/rsigma-dependencies/`. No sibling checkout is required.

The [runner manifest](../rsigma-antalya-runner/Cargo.toml) enables TLS by
default. Its [lockfile](../rsigma-antalya-runner/Cargo.lock) resolves the core,
optional features and test dependencies from local paths and crates.io.
Use `--no-default-features` for the HTTP-only build.

## LO dispatch

For Promise task intake and GNAP dispatch, depend on
[`rsigma-antalya-lo`](../rsigma-antalya-lo/Cargo.toml) alongside the runner.
Import intents from `rsigma_antalya_lo` and snapshot dispatch types from
`rsigma_antalya_lo::retention`. This replaces the runner's former `lo` feature.
The [adapter lockfile](../rsigma-antalya-lo/Cargo.lock) pins Promise, GNAP,
LO, LO Commons and the LO Rustls provider. Update the adapter manifest and
lockfile together when changing a dependency.

Run from the root so Cargo finds the [Gitea index](../.cargo/config.toml).
Supply `CARGO_REGISTRIES_GITEA_TOKEN` through your secret manager as
`Bearer <read-token>` for Gitea `ops`.

After runner setup, use the locked adapter directly. GNAP resolves the LO
Ledger VSR client. The adapter needs no local database package or generated
dependency under `target/`. Hosts embedding the adapter should preserve the
four registry overrides from its `[patch.crates-io]` table at the root of
their workspace. Check the resolved versions and hashes before deployment.

From the repository root, use Python 3.11 or newer for the lockfile checks.
Once the locked sources are cached, inspect the graph without contacting
the registry.

```sh
python3 -m unittest discover -s tests -p test_dependency_locks.py
cargo tree --locked --offline --manifest-path rsigma-antalya-lo/Cargo.toml \
  --features lo-test --edges normal,build,dev -i lo-ledger-vsr
```

Activate a Python virtual environment and run the adapter checks.

```sh
cargo test --locked --manifest-path rsigma-antalya-lo/Cargo.toml --features lo-test --all-targets
python3 -m pip install --require-hashes -r rsigma-antalya-lo/tests/catalogue-test-requirements.lock
PYTHONPATH=rsigma-antalya-runner/scripts python3 -m unittest discover -s rsigma-antalya-lo/tests -v
```

The `lo-test` feature adds permit and recovery assertions to the shared
`execution`, `hot_copy`, `live_antalya`, `output` and `snapshot_plan` targets.
Live cases still require their named services. The Python check reads the
pinned GNAP schemas through offline Cargo metadata.
