# Sigma rules and exception registry

Shared rules and tests come from a pinned Git commit. Lookout governs operational
exceptions in PostgreSQL. A trusted builder combines both into an immutable V1
package, prepared once by RSigma and admitted by the SQL or native host.

## Responsibilities

| Component | Responsibility |
|---|---|
| Git rule repository | Detection/correlation sources, shared filters and tests pinned by commit and paths |
| Lookout PostgreSQL Store | Immutable exception bodies, qualification, attributed decisions, authority, generations and deployment receipts |
| Normalizr | Trusted `ecspect.target.ingestion_site.id`, preserved through publication and replay |
| `scripts/registry.py` | Deterministic packages from exact local Git blobs and an approved snapshot |
| `rsigma-data::registry` | Strict V1 decoding, scope/context/lease checks, effective and observation ASTs |
| Governed runner | Source-bound SQL preparation and execution admission |
| Detectr `RegistryPackage` | Native matching with the fixed site mapping and wall-clock admission |
| Pipelinr | Orchestration, input custody, refresh and alert delivery |

Snapshots and packages are immutable exports. Shared Git filters have Sigma
semantics but do not acquire operational approval or expiry. Exception predicates
use the existing Sigma compiler/evaluator; there is no separate Cedar exception
compiler or event matcher. Pipelinr's installation registry is a separate object.

## Predicate semantics

Each exception names exact detection IDs and an approved site-and-behavior
candidate. Its Sigma Filter has one outer negation:

```text
candidate = positive_exact_site_guard AND approved_behavior
observed_input = detection_after_shared_Git_filters AND candidate
effective_detection = detection_after_shared_Git_filters AND NOT(union_of_enforced_candidates)
```

Every candidate branch must imply exact `site.id|cased` matching. The host maps
that logical field to Normalizr's trusted extension. Missing, null, empty,
unknown or differently cased sites do not grant exceptions. Unsupported guard
proofs are refused. See the [authoring policy](docs/registry-package.md#wire-format-and-authoring-policy).

`observe` counts targeted detection matches before all operational exclusions;
overlapping observations count independently. `enforce` removes targeted matches
before dependent correlations. Neither changes raw events, unrelated matches,
correlation keys or cross-site grouping. Observation is not a final-alert
counterfactual; that requires separate correlation evaluation or replay.

## Governance

A revision requires owner, ticket, reason, mode, finite validity, the pinned Git
commit and exact detection IDs. Owner, author and approver are separate roles.
Exceptions have no environment/pipeline selectors; deployment `Scope` retains
tenant, environment and pipeline for authority and audit.

Lookout retains immutable proposals and approval/revocation decisions with
optimistic generations and idempotency keys. Analyst proposals also retain their
investigation, evidence and disposition. Activation requires qualification of the
exact body and a current human-approver grant. Compiler, processing and catalogue
identities must match the deployed package; changed rules require requalification.
Tags never expand exception targets automatically.

## Identity and admission

The digest covers exact package bytes, Git files, scope, context and snapshot.
Snapshots lease at most 300 seconds; admission ends at the earliest lease end,
future exception start or active exception end, including observe revisions.
Revocation reaches disconnected consumers through replacement or expiry.

Prepared collections expand filters once. Decoding is not a timer: governed host
APIs enforce admission, and ordinary YAML APIs do not acquire that authority.
Failed refresh cannot extend a lease. The SQL host bounds start admission and
transport deadline; an admitted request may finish with its original evidence.
Detectr checks wall-clock validity before and after finite execution. Historical
replay requires explicit host authorization.

See [package construction and APIs](docs/registry-package.md),
[SQL admission](docs/runner-consumer.md#governed-site-exceptions) and
[continuous host responsibilities](docs/continuous-host.md). ATT&CK Detection
Strategies remain [prepared enrichment](docs/attack-detection-strategies.md),
separate from approvals and exception targeting.

The [local governed lifecycle qualification](tests/registry-lifecycle/README.md)
runs trusted-site normalization, native and SQL candidate qualification, human-role
approval, retained deployment, LO execution and immutable destination recovery
against owned PostgreSQL, Antalya and optionally Elasticsearch services.
