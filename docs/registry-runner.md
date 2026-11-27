# Executing registry packages

The Git [package builder](registry-package.md), `rsigma_data::registry`, and
`rsigma_antalya_runner::registry::RegistryDeployment` implement preparation of
scoped rule packages. Lookout's `lookout-store` registry persists operational
exceptions, desired packages and acknowledgements in PostgreSQL. The trusted
host connects these application APIs; there is no registry HTTP service or
background activation controller in the RSigma library. The separate trusted
[local activation bridge](registry-activation.md) implements a file-host control
plane with pre-expiry refresh and explicit acknowledgement.

## Preparation and activation

1. Compute `RegistryDeployment::context` from the actual `SourceManifest`,
   `RegistrySettings`, and the loaded MITRE catalogue's SHA-256. The processing
   digest includes source versions, field mappings, retained clock policy and
   schedule settings. The launcher supplies the actual compiler artifact digest.
2. Export an approved exception snapshot from Lookout and build a package from a
   full local Git commit and explicit file paths. Retain its exact JSON bytes.
3. Call `RegistryDeployment::compile` with those bytes, the expected package
   digest, trusted execution scope and actual runtime inputs. This validates the
   entire collection, all emitted queries, source tenant and schedules. A failure
   returns no deployment. Helper rules omitted by Sigma `generate` semantics
   remain in the retained collection but are not advertised as runnable rules.
4. Record the desired package in Lookout using its optimistic generation checks.
   The host installs the completely prepared object under the current desired
   generation, then acknowledges that exact package and generation. An
   acknowledgement is a trusted host report; a database transaction cannot prove
   that a separate process swapped its configuration. If acknowledgement loses a
   generation race, the host must stop new dispatch from that candidate and
   re-read desired state; RSigma supplies no cross-process activation fence.
5. Prepare a scheduled interval through `prepare` or `prepare_all`. For multiple
   rules, `prepare_all` converts the collection once. Flat detection requests can
   use the existing `PreparedDetectionBatch` API. Authorize each request through
   the existing governed host path and submit it to `Runner`.

The exception is part of the target rule's predicate before field mapping and
correlation compilation. It does not filter the common input for unrelated
rules. Mandatory source tenant and authorization restrictions remain in force.
Only explicit detection IDs are exception targets; correlation-level
post-aggregation exclusions are not implemented.

## Validity and rollback

Exception selection is frozen at the PostgreSQL snapshot's `issued_at`, in
operational Unix seconds. The package expires at the earliest of its snapshot
lease, the end of an active applicable exception, or the start of a future
applicable exception. Snapshot leases are at most 300 seconds. The effective
meaning of retained bytes never changes with the clock.

The runner checks validity at preparation, authorization, local queue admission
and synchronous dispatch. Batched requests retain the intersection of their
members' leases; detached requests retain the same admission guard. Expired
prepared transport is consumed and refused before sending a data query. The
lease is also bound into the query fingerprint and managed deployment revision.
An ordinary deployment cannot acquire the same managed revision by copying its
rule text and release label.

This is a local dispatch bound. It neither cancels already admitted queries nor
provides a receiver-side revocation fence. Hosts must maintain their operational
clock and independent LO authorization. Exception revocation removes that
revision from new snapshots and refuses acknowledgements of the old generation.
Removing a registry grant prevents that caller from obtaining new snapshots or
acknowledging packages. A disconnected runner can retain an existing lease until
its deadline. Renewal failure stops subsequent
managed dispatch. Choose shorter leases where needed.

Retained bytes can be rolled back only while their exception generation and lease
are still current. Otherwise rebuild the earlier Git commit using a fresh
snapshot of current exceptions. Old package bytes cannot resurrect a revoked or
expired exclusion.

`state_compatibility_id` binds the complete effective YAML, deployment scope,
source, clock, compiler, catalogue and schedule. A lease-only renewal changes
the audit/package revision but preserves this compatibility identity. A host
may transfer retained state only after matching it; different identities require
fresh state or an explicit replay. RSigma does not migrate Lookout checkpoints
or running evaluator state automatically.

## Console and qualification

The `registry_prepare` example is a local preparation console. It accepts a
configuration object containing `scope`, `settings`, `catalogue` and an existing
versioned retained `source` manifest (including its window). It restores the
source through the normal checked constructors. Detached ECSpect projections
must be bound by a host application; the console supplies no external projection
resolver.

```sh
cargo build --locked --manifest-path rsigma-antalya-runner/Cargo.toml \
  --example registry_prepare
# Emit context.json before building the package.
registry_prepare context config.json > context.json
registry_prepare prepare config.json package.json EXPECTED_SHA256
```

The second command emits the validated package identity, exception generation,
validity, state compatibility identity and source-qualified SQL requests. It
sends no SQL and does not acknowledge activation. `match_run` and
`batch_match_run` retain the existing output and LO invocation contracts for
requests from an installed `RegistryDeployment`.

The [local demonstration](../tests/registry/README.md) exercises Git, real
PostgreSQL storage and the pinned Antalya SQL engine. Unit/integration tests
cover scope, source substitution, expiry, batching, detached dispatch,
correlation helpers and state compatibility. Git/PG work occurs only in
preparation; no event path reads either store. Rule selections share one
immutable parsed collection. These structural bounds and correctness checks do
not constitute a throughput or production activation qualification.
