# Pinned build dependencies

This source snapshot supplies the Antalya client and LO dependency closure used
by the runner. It contains no RSigma core or runner copy, release assets, plans
or qualification logs. Runner code lives in this repository; RSigma core sources
are reconstructed from the root upstream pin and patches under `local/`.

- Antalya client: `4a09f50a289e32733f87f0f7a05e5f5cdd875de1`, package 0.1.1.
- LO sources: `fb1c0f510634e0b5d57e0ea668d57a48ec837cb1`.
- File hashes, modes and package identities: `manifest.json`.
- Restore/verification tool: `../scripts/source_bundle.py`.

The manifest covers only the local packages required by this consumer. Registry
packages are pinned separately by `../Cargo.lock`. Update the selected sources,
manifest and lockfile together when changing a dependency; rerun the runner tests.
Third-party license and source files retain their original contents.
