# Maintaining the upstream dependency

`upstream.lock.json` pins the upstream repository and commit, the ordered patch
hashes, and the exact reconstructed Git tree. `prepare` requires Git, Jujutsu and
Python 3.10+. The committed Cargo locks pin registry dependencies separately.

Upstream RSigma retains its MIT licence; our contributions use Apache 2.0.
See [licensing and third-party notices](../THIRD_PARTY_NOTICES.md).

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
new canonical checkout. This makes the native runner resolve the candidate
sources at its normal Cargo paths.

Before publishing the pin, run the root README tests, the runner's unit and
boundary checks and the real Antalya engine checks. Detection and correlation
run natively; this integration does not maintain a WASM/WASI qualification target.
For changes to snapshots, projections, deduplication or transport, also run the
live runner/Iceberg fixtures. Commit the pin, patches and any adapter changes in
one reviewed Jujutsu change. No release or tag is needed.

## Patch scope

The maintained patch currently contains the ClickHouse backend and tests,
correlation conversion hooks, CLI/MCP registration, CLI feature-gating fixes,
the converter dependency lock change, strict Sigma Filter target/logsource parsing, chained positional paths with
exact literal spelling, temporal selector evaluation, evaluator correctness fixes, precise JSON numeric
parsing, bounded configurable daemon HTTP admission, exact ATT&CK external-reference
matching before STIX result pagination, and the Rust toolchain
adjustment. It also includes the optional prepared ATT&CK Detection Strategy
enricher, retention of top-level `x_*` properties through STIX store import/reload,
and separate catalogue export described in
[ATT&CK context](attack-detection-strategies.md).
Unchanged parser/evaluator source and upstream documentation stay
upstream.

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

The patched evaluator exports correlation snapshot schema version 8. It retains
the monotone evaluation clock, computational contributions and original event
evidence. Source, input-decoder, effective rule, routing and field-access semantics
are bound to the state. Strict import validates the complete snapshot before
mutation; duplicate wire keys and conflicting identities are refused.

Event and evaluation clocks preserve signed Unix seconds, including dates before
1970. Evaluator inputs are clamped symmetrically to half the Int64 range; window
arithmetic uses wider integers. Numeric and ISO timestamp fields retain pre-epoch
dates; numeric magnitudes above 10^12 are interpreted as milliseconds, and
fractional times floor to the earlier integer second. The snapshot binds this
clock behavior. Schema 8 also preserves unsigned
64-bit original fields and exact numeric matcher bindings. Older snapshots may
have lost original clocks or rounded unsigned values; that state cannot recover
the original input. The HIR cache uses schema 5 and rejects older cached rules
whose unsigned constants may already have been rounded.

Older or unversioned snapshots are rejected. Rebuild state by replaying retained
events; do not relabel an old snapshot. Compatible live reload can retain
independent unchanged state and reports affected resets with typed causes. It
does not make incompatible persisted snapshots interchangeable.

Child IDs and names resolve to one identity, and independent child groups
propagate separately. Multi-field `value_count` keys retain UTF-8 byte-length
prefixes, so embedded separators cannot merge distinct tuples. Single-field
scalar rendering is unchanged, including null/string-null equivalence.
Evaluator snapshot versions are separate from runner source-plan versions.
