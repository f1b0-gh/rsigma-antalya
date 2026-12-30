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

Run from the root so Cargo finds the [Kellnr index](../.cargo/config.toml).
You need access to those Git revisions and the Kellnr registry. Use Cargo's
token credential provider if authentication is required.

After runner setup, prepare the adapter's [pinned LO Commons checkout](../rsigma-antalya-lo/lo-commons.lock.json).
GNAP pulls in the TiKV client through its multisite support. The
[manifest patch](../rsigma-antalya-lo/patches/tikv-client.patch) keeps LO's
client source and updates Tonic, Prost and fail so the adapter uses one
Rustls stack and no longer resolves rand 0.7. The public runner skips this step.

```sh
python3 scripts/upstream.py prepare --lock rsigma-antalya-lo/lo-commons.lock.json \
  --destination local/upstream/lo-commons
```

Cargo applies dependency overrides at the workspace root. Hosts embedding this
adapter must carry the adapter's patch tables into their root manifest and
adjust the TiKV path. Hosts that connect to TiKV through Tonic must select a
Rustls process provider before opening TLS connections when both AWS-LC and
ring are enabled.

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
