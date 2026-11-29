# Pinned build dependencies

The source archive supplies `antalya-rs` 0.1.1. The restore tool checks its
archive digest, file hashes, modes and package inventory before exposing a fresh
tree. [Manifest](../rsigma-antalya-runner/dependencies/manifest.json) · [Restore command](runner.md#setup)

Cargo selects exact Git revisions for Promise, GNAP, LO and LO Commons. Update
the manifest and lockfile together when changing a dependency. Default features
are `tls` and `lo`. The `lo-test` feature adds integration fixtures. Core SQL
can build with `--no-default-features`. Reconstruct the RSigma core crates from
the repository's upstream pin and patch. [Manifest](../rsigma-antalya-runner/Cargo.toml) · [Lockfile](../rsigma-antalya-runner/Cargo.lock)
