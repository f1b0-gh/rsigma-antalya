# Pinned build dependencies

This source snapshot supplies only the Antalya client, commit
`4a09f50a289e32733f87f0f7a05e5f5cdd875de1`, package 0.1.1. File hashes, modes
and package identities are in `manifest.json`; use
`../scripts/source_bundle.py` to restore and verify a fresh tree.

The runner consumes LO dependencies directly from exact published Git revisions:

- Promise: `c2a3eb77f3d98c4ba726ead98df1bd14ab3e8395`.
- GNAP: `e242577ffff8e11fc3b60e9b34518ae8c0a28959`.
- LO: `311f085e122cdc758fa74010bd89c87f38cd739c`.
- LO Commons: `0a4fb090d9420ab3db8d9fe0ac2d01647b9230f4`.

`Cargo.toml` and `Cargo.lock` retain the selected feature graph. The `lo` feature
(default) enables the existing task and signed transport adapters; `lo-test`
additionally enables their integration fixtures. Core SQL consumers can disable
default features. No mutable sibling LO checkout or embedded LO source archive
is required. RSigma core is reconstructed from the root upstream pin and patch.

Update reviewed sources and lockfiles together when changing a dependency, then
run the affected consumer checks. Third-party license files retain their original
contents.
