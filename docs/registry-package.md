# Building a scoped Sigma rule package

A registry package contains the exact UTF-8 rule files selected from one Git
commit, a tenant's approved exception snapshot, and the runner's deployment
scope and context. The builder runs on a trusted host with Python 3 and Git on
a POSIX filesystem. The retained package bytes can be loaded after the Git
checkout is gone.

## Build from a local repository

Export the tenant snapshot from Lookout. Supply the expected scope and the
runner's context in separate JSON files. The scope contains `tenant`,
`environment`, and `pipeline`. The context contains the lowercase SHA-256
identities `compiler`, `processing`, and `catalogue`. Use the identity
derived from the runner's actual inputs for each field.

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

Supply the full lowercase Git commit ID and explicit paths relative to the Git
root. The builder reads regular Git blobs and preserves the exact UTF-8 text,
including line endings. It works entirely from the local object store and
refuses symlinks, submodules and existing output paths. The same commit, file selection,
scope, context and snapshot produce the same JSON bytes, regardless of the
order in which file paths are supplied.

The SHA-256 of the entire JSON file, including its final newline, is the
package ID. Keep the original bytes when storing or transporting packages. The
digest checks integrity when compared with the expected package ID. The trusted
build and storage path establishes the provenance of those bytes.

## Package and exception validation

The package and snapshot use version 1. Package JSON is limited to 2 MiB,
with up to 128 selected files, 128 exception revisions and 256 KiB of YAML
across the inputs. The effective combined YAML has the same 256 KiB limit. The decoder also
bounds expanded scalars and nodes before materializing YAML values.
It checks the package's scope and context against the trusted
execution configuration. It refuses parser diagnostics, ambiguous rule
identities, malformed filters and unsafe paths. Every detection and correlation
needs a unique explicit rule ID.

The snapshot contains `tenant`, `generation`, `issued_at`, `valid_until`,
and `exceptions` in addition to its version. Each revision contains `id`,
`revision`, `tenant`, nullable `environment` and `pipeline`, `rule_commit`,
`rule_ids`, `filter_yaml`, `valid_from`, `valid_until`, and `reason`.
Use an explicit JSON `null` for each scope dimension an exception leaves open.
The snapshot omits revoked revisions.

An applicable exception pins the package's complete Git commit and names exact
detection IDs in both `rule_ids` and the filter's `rules`. An exception
contains one Sigma Filter with a negated condition. The following filter
excludes inputs matching the approved administration predicate.

```yaml
title: Approved administration window
logsource:
  category: authentication
filter:
  rules:
    - 103e1bde-3aa8-4b69-aed8-3f69e6314ce3
  approved:
    User: admin
  condition: not approved
```

The filter keeps inputs that fail the approved predicate. An excluded input can
also cease to contribute to correlations that consume the targeted detection.
Regular Git-managed shared filters use the existing Sigma semantics.

The package selects matching revisions at the snapshot's issue time. Snapshot
times are Unix seconds and the lease runs for at most 300 seconds. The package
expires at the earliest of the snapshot's lease end, the start of a future
matching exception, and the end of an active matching exception. Re-export the
snapshot and rebuild at that boundary. The runner uses this interval to admit
new queries. An already running query can finish after the boundary.
