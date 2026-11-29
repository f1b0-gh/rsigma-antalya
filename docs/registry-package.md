# Building a governed Sigma rule package

A V1 package binds exact UTF-8 rule files from one Git commit, an approved
Lookout PostgreSQL snapshot, deployment scope and compilation context.

## Build from a local repository

Export the approved snapshot with Lookout's `Store::site_registry_snapshot`.
Supply `scope.json` with `tenant`, `environment` and `pipeline`. In `context.json`,
supply lowercase SHA-256 digests for `compiler`, `processing` and `catalogue`
from the installed host. Processing must bind logical `site.id` to Normalizr's
trusted `ecspect.target.ingestion_site.id`.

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

Use a full lowercase commit ID, explicit relative paths and a new output path.
The builder sorts the paths, reads regular Git blobs and preserves line endings.
It rejects symlinks and submodules. Retain the entire output, including its final
newline, as the SHA-256 package identity.

## Wire format and authoring policy

Package and snapshot both require `version: 1`. Snapshot fields are `version`,
`tenant`, `generation`, `issued_at`, `valid_until` and `exceptions`. Each
exception contains these fields.

```text
id, revision, tenant, rule_commit, rule_ids, filter_yaml,
valid_from, valid_until, reason, owner, ticket, mode
```

Supply a nonblank owner and ticket, an `observe` or `enforce` mode, and a finite
interval with `0 <= valid_from < valid_until`. Exception revisions apply to the
tenant. Authority for the deployment also checks environment and pipeline.
Each detection and correlation needs a unique ID. Exception metadata and YAML
must name the same nonempty set of exact detection IDs at the pinned commit and
use compatible logsources.

Wrap the candidate in one negation.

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

Site IDs match `[a-z0-9][a-z0-9_-]{0,63}` case-sensitively. A conjunction
needs a proved site guard and every disjunction branch needs one. Wildcards,
empty or null values, negative-only guards and case-insensitive comparisons
fail. Selectors and nested array scopes can express behavior below a guarded
conjunction.

## Prepared collections and observation

`PreparedPackage::decode` checks the expected scope, context, time and Sigma
content. `original_collection()` expands shared Git filters. `collection()` adds
active enforced filters. Each `observations()` entry carries the observe
revision, target IDs and a detection-only AST for its positive candidate after
shared filters and before every operational exclusion. Overlapping observations
retain independent counts. `yaml()` contains original Git files and active
enforced filters. Use the prepared collections for observation and execution.

Limits are 2 MiB of JSON, 128 rule files, 128 revisions, 256 KiB combined input
YAML and 16 MiB of serialized observation collections. The decoder also bounds
parsed YAML and expansion, and refuses unknown fields, modes and parser diagnostics.

## Lease, host admission and retained history

Select revisions at snapshot issuance in Unix seconds. The exclusive admission
end is the earliest of the snapshot lease end (at most 300 seconds after issue),
a future revision's start or an active revision's end. `check_valid_at(now)`
checks the interval at the supplied instant. The host owns wall-clock checks,
refresh and historical replay authorization. Failed refresh preserves the original
expiry. [SQL admission and restoration](runner-consumer.md#governed-site-exceptions) ·
[Governance responsibilities](../sigma-registry.md)
