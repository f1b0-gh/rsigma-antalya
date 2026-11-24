# Maintaining the upstream dependency

`upstream.lock.json` pins the upstream repository and commit, the ordered patch
hashes, and the exact reconstructed Git tree. `prepare` requires Git, Jujutsu and
Python 3.10+. The committed Cargo locks pin registry dependencies separately.
The initial pin retains the already-qualified RSigma base; restructuring the
repository does not itself upgrade it.

## Edit our changes

```sh
python3 scripts/upstream.py prepare
cd local/upstream/rsigma
jj status
# Edit sources and tests. Jujutsu records the changes in this checkout.
```

Run the relevant Rust tests, then export from the repository root. Set
`UPSTREAM_NEW` to the full `revision` from `upstream.lock.json` when keeping the
same upstream base, or the reviewed new upstream commit after a rebase:

```sh
python3 scripts/upstream.py export \
  --checkout local/upstream/rsigma --revision "$UPSTREAM_NEW" \
  --output local/export-reviewed
```

The output directory must be new. Export snapshots nonignored files with
Jujutsu, rejects unresolved conflicts and unsnapshotted files, and replays the exported
patch against the declared upstream repository in a fresh checkout to verify its
tree. Export therefore needs access to that repository. This proves reconstruction, not behavioral
correctness. Review the patch and run integration tests before adopting it.

## Rebase onto a new upstream commit

Use a separate candidate so the currently pinned checkout remains available:

```sh
python3 scripts/upstream.py prepare --destination local/upstream/candidate
cd local/upstream/candidate
jj bookmark create integration -r @-
jj git fetch --remote origin
jj log -r 'remote_bookmarks()' --limit 10
# Set UPSTREAM_NEW to the full, reviewed upstream commit ID.
jj rebase -s integration -d "$UPSTREAM_NEW"
jj status
```

Resolve conflicts in the candidate and inspect the resulting changes. Run the
converter/parser/evaluator tests against `local/upstream/candidate/Cargo.toml`.
Export with `--checkout local/upstream/candidate`, the new base commit and a fresh
output directory. Do not point the pin at a moving branch or tag.

To adopt an export, copy its `patches/rsigma/` contents and `upstream.lock.json`
together into this repository, removing superseded patch files only after
review. Preserve any unexported work in the old `local/upstream/rsigma` checkout
before replacing it. A clean, reproducible checkout can be removed; retain only
useful verification evidence under `local/`. Run `prepare` to reconstruct the
new canonical checkout. This makes the runner and WASM fixture resolve the
candidate sources at their normal Cargo paths.

Before publishing the pin, run the root README tests, the runner's unit and
boundary checks, the WASM build/self-test, and the real Antalya engine checks.
For changes to snapshots, projections, deduplication or transport, also run the
live runner/Iceberg fixtures. Commit the pin, patches and any adapter changes in
one reviewed Jujutsu change. No release or tag is needed.

## Patch scope

The maintained patch currently contains the ClickHouse backend and tests,
correlation conversion hooks, CLI/MCP registration, CLI feature-gating fixes,
the converter dependency lock change, strict Sigma Filter target/logsource parsing,
temporal selector evaluation, and the Rust toolchain adjustment. Unchanged parser/evaluator source and
upstream documentation stay upstream.

The initial patch is an exact functional extraction from the qualified code.
Before proposing upstream PRs, split it into focused changes (for example,
generic correlation behavior, backend implementation and CLI/MCP registration).
The runner, LO bindings, dependency bundle and synthetic corpus remain in our
repository. Upstream acceptance can then remove patches rather than create
another copy of those files.

## Offline and local work

`prepare --source /path/to/existing/git/repository` can fetch the pinned object
from a local Git repository; the revision, patch and tree checks still apply.
Cargo needs a populated registry cache for `--offline` builds.

Preparation never resets an existing checkout. If it reports local changes or
a different pin, keep that checkout and use `--destination` for another one.
The generated tree is ignored by the parent repository: export source changes
before publishing, and keep local backups of work in progress.

## Evaluator state compatibility

The patched evaluator exports correlation snapshot schema version 2. Multi-field
`value_count` keys use UTF-8 byte-length prefixes; embedded separators cannot merge
distinct tuples. Version 1 and unversioned snapshots are rejected on import,
because their composite keys cannot be decoded unambiguously. Rebuild evaluator
state by replaying retained events; do not relabel an old snapshot as version 2.
Single-field scalar rendering is unchanged, including null/string-null equivalence.
This evaluator snapshot version is separate from runner source-plan versions.
