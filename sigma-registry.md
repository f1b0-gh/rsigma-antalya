# Sigma registry, ATT&CK references and execution exceptions

The registry integration uses local Git for detection sources and PostgreSQL
in Lookout for operational exception revisions and deployment records. RSigma
prepares immutable packages for an explicit tenant, environment and pipeline.
See [package construction](docs/registry-package.md) and the
[runner contract](docs/registry-runner.md) for the implemented formats and APIs.

| Content | Authority |
|---|---|
| Sigma rules and durable shared filters | Explicit files from a full Git commit |
| Operational exceptions and approval/revocation history | Lookout PostgreSQL |
| Desired package and host acknowledgement | Separate versioned Lookout records |
| Executable rule collection | Exact retained package bytes, checked by RSigma |
| Runtime source, compiler and MITRE identities | Trusted host inputs verified against the package |

A local Git repository managed with Jujutsu is sufficient. Construction does not
read dirty worktree files or require GitLab. Lookout's application adapter owns
identity and authority; database administrators provision the registry's tenant,
scope and manager bindings. The local admin console is an operator tool, not an
unauthenticated web API.

Operational exceptions target exact detection IDs and pin a complete rule
commit. An applicable exception is a validated Sigma Filter applied before
mapping and SQL compilation. An excluded event also stops contributing through
that rule to dependent correlations; other rules keep their own predicates.
Changing the rule commit requires explicit requalification of its applicable
exceptions. Broader and narrower applicable exclusions compose; a narrower
scope does not implicitly cancel a broader exclusion.

A package binds the actual source/mappings, clock policy, schedule, compiler,
MITRE catalogue identity and approved exception snapshot. Preparation validates
all emitted queries before returning an installable object. Short operational
leases bound stale exceptions, including requests queued before expiration.
Rollback uses retained valid bytes or rebuilds old Git rules with current
exceptions; state transfer requires the explicit compatibility identity.

The optional [ATT&CK context enricher](docs/attack-detection-strategies.md)
resolves technique references to Detection Strategies and Analytics, with compact
alert references and a separately retained catalogue. Its catalogue identity can
be pinned in a registry package. This does not turn MITRE prose into executable
rules or prove implementation of an Analytic. Author-declared Analytic mappings
and catalogue download/discovery are not registry features.

The [demonstration](tests/registry/README.md) links the storage and preparation
APIs and checks actual SQL exclusions and correlation contributions. The host
owns activation orchestration, durable progress and alert delivery under
the [runner consumer contract](docs/runner-consumer.md). The
[local activation bridge](docs/registry-activation.md) connects attributed analyst
proposals, compiler tests, separate human approval and automatic lease refresh.
Pipelinr's [continuous host adapter](docs/continuous-host.md) retains scheduled
work and delivery progress with a configurable PostgreSQL or Elasticsearch
destination. These host adapters require installed execution authority; local
qualification does not establish a production rollout. The detailed lifecycle
design discussion stays in Lookout's ignored local notes.
