# Building a governed Sigma rule package

A package retains exact UTF-8 rule files from one Git commit, an approved
PostgreSQL exception snapshot, deployment scope and compilation context. Rules
and their tests remain in Git; Lookout PostgreSQL remains the operational source
of truth for exception bodies and decisions. JSON exports are immutable build
inputs, not a second editable exception inventory.

## Build from a local repository

Export a v2 snapshot with Lookout's `Store::site_registry_snapshot`. Provisioning,
proposal, qualification and human approval are described in the companion
`lookout/crates/lookout-store/README.md`. Legacy `registry_snapshot` and the
`registry-admin snapshot` console command retain v1 semantics.

Supply `scope.json` with `tenant`, `environment` and `pipeline`, and `context.json`
with lowercase SHA-256 `compiler`, `processing` and `catalogue` identities derived
from the host's actual inputs. Processing identity must bind the physical mapping
of logical `site.id` to Normalizr's trusted `ecspect.target.ingestion_site.id`.

```sh
python3 scripts/registry.py \
  --repo /path/to/local/rules \
  --commit "$rule_commit" \
  --scope scope.json \
  --context context.json \
  --snapshot snapshot.json \
  --output package.json \
  rules/login.yml rules/login_burst.yml
sha256sum package.json
```

Use a full lowercase Git commit ID and explicit relative paths. The builder reads
regular local Git blobs, preserving UTF-8 text and line endings. It refuses
symlinks, submodules and existing output paths. Identical inputs produce identical
bytes regardless of supplied path order. The package version equals its snapshot
version. The package ID is SHA-256 of the entire output, including its final
newline. Retain those exact bytes for transport and audit.

## V2 wire and authoring policy

Package and snapshot both use version 2. The snapshot fields are `version`,
`tenant`, `generation`, `issued_at`, `valid_until` and `exceptions`. Each exception
contains exactly:

```text
id, revision, tenant, rule_commit, rule_ids, filter_yaml,
valid_from, valid_until, reason, owner, ticket, mode
```

`mode` is `observe` or `enforce`. Owner and ticket must be nonblank. Owner is
separate from the author and approver. Validity is an explicit finite interval
with nonnegative start strictly before its end; duration policy belongs to the
approval authority. There are no exception-level environment/pipeline selectors.
Deployment scope still governs execution authority and provenance.

Both metadata and YAML name the same nonempty exact detection IDs. Correlation
IDs, wildcard targets, unresolved targets and incompatible logsources are refused.
Every detection and correlation in the package needs a unique explicit ID.
An active exception pins the complete selected Git commit, preventing silent
target drift on rule updates.

The filter contains one outer negation around the positive candidate:

```yaml
title: Approved Paris administration window
logsource:
  category: authentication
filter:
  rules:
    - 103e1bde-3aa8-4b69-aed8-3f69e6314ce3
  approved_site:
    site.id|cased: paris
  approved_behavior:
    User: admin
  condition: not (approved_site and approved_behavior)
```

Site IDs follow `[a-z0-9][a-z0-9_-]{0,63}` and use exact case-sensitive matching.
Every candidate OR branch must imply a positive exact site guard. The bounded
structural validator accepts a conjunction with a guarded term and requires every
disjunction branch to be guarded. Wildcard, empty, null, case-insensitive or
negative-only site constraints do not establish a guard. Selectors and nested
array scopes can express behavior beneath an explicit site conjunction but cannot
independently prove applicability. Unsupported proofs are refused, not guessed.
Behavior remains a Sigma expression and uses the existing parser and expander.

## Prepared collections and observation

`PreparedPackage::decode` validates expected scope, context, time and Sigma content.
`collection()` returns the effective AST with shared Git filters and active
`enforce` filters expanded together exactly once. `original_collection()` retains
the shared Git-filtered detections without operational exclusions.

Each `observations()` entry contains an exception ID, revision, mode, exact target
IDs and a detection-only AST intersecting the positive candidate. These candidates
are measured after shared Git filters and **before every operational enforced
exception**. Overlapping observation revisions each retain their own counts.
Observation does not suppress inputs, mutate correlations or claim final-alert
counterfactual results. Native and SQL hosts compile these same collections.
`yaml()` includes original Git files and active enforced filters only; it is not
an observation or governed-admission API.

Package JSON is bounded to 2 MiB, 128 files, 128 revisions and 256 KiB combined
input YAML. YAML scalars/nodes and filter expansion have additional budgets;
materialized observation collections share a 16 MiB serialization budget. Parser
diagnostics, unknown JSON fields and unknown modes are refused.

## Lease, host admission and retained history

Snapshots use Unix seconds and a lease of at most 300 seconds. Selection occurs
at snapshot issuance. The resulting interval ends at the earliest lease end,
future exception start or active exception end, including observe revisions.
`check_valid_at(now)` requires the inclusive start and exclusive end. The decoder
is pure and does not monitor a clock after returning.

Governed runner and Detectr adapters retain package digest, generation, scope,
context and validity with the prepared ASTs. Their explicit registry APIs apply
admission checks; ordinary YAML APIs do not acquire governance automatically.
The host owns refresh and historical replay authorization. A failed refresh never
extends the old lease, and an expired retained package remains audit evidence
without becoming authorized for ordinary new work. See
[registry responsibilities](../sigma-registry.md) and
[governed SQL admission](runner-consumer.md#governed-site-exceptions).

V1 transport remains readable with its original nullable deployment selectors and
enforcement semantics. V1 consumers refuse v2, and snapshots cannot silently mix
shapes. Lookout refuses a v2 snapshot while an applicable active v1 approval
remains: replace it with an independently qualified site revision or revoke it
explicitly. Never null legacy selectors or rewrite historical bodies in place.
