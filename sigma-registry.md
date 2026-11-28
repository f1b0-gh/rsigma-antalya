# Sigma rules and exception registry

Shared detection and correlation rules come from a pinned Git commit. Operational
exceptions are versioned Sigma Filters governed by Lookout in PostgreSQL. A
trusted builder combines exact Git files and an approved snapshot into immutable
bytes. RSigma prepares effective and observation ASTs; governed host adapters bind
those collections to source, context, identity and bounded execution admission.

## Responsibilities

| Component | Responsibility |
|---|---|
| Git rule repository | Detection/correlation sources, shared filters and tests pinned by commit and paths |
| Lookout PostgreSQL Store | Canonical revision bodies, attributed decisions, qualifications, authority, generations, exact packages and deployment receipts |
| Normalizr | Trusted ingestion site provenance at `ecspect.target.ingestion_site.id`, preserved in publication and replay |
| `scripts/registry.py` | Bounded deterministic packages from exact local Git blobs and a supplied snapshot |
| `rsigma-data::registry` | Strict v1/v2 decoding, identity/context/lease validation and shared Sigma AST preparation |
| Governed runner adapter | Source-bound SQL preparation and execution admission using the prepared collections |
| Detectr `registry::RegistryPackage` | V2 native bridge, fixed site mapping, effective/observation engines and wall-clock checks before and after finite execution |
| Pipelinr | Host orchestration, custody and delivery; its installation resource registry remains a separate object |

Snapshots and retained packages are exports, never a second editable exception
store. Shared Git filters retain Sigma semantics but do not acquire operational
approval or expiry by merely appearing in a collection. There is no Cedar
exception compiler or second event matcher. Existing unrelated authorization and
Detectr's post-match diagnostic profiles remain separate.

## V2 predicate semantics

A revision names a nonempty exact set of detection IDs in both metadata and YAML.
Its compatible Sigma Filter has one outer negation around an approved candidate:

```text
candidate = positive_exact_site_guard AND approved_behavior
observed_input = detection_after_shared_Git_filters AND candidate
effective_detection = detection_after_shared_Git_filters AND NOT(union_of_enforced_candidates)
```

Logical `site.id` maps to Normalizr's trusted physical extension. Site IDs are
case-sensitive `[a-z0-9][a-z0-9_-]{0,63}`. Every candidate OR branch must imply an
exact `site.id|cased` guard. Missing, null, empty, unknown or differently cased sites
never grant an exception. Bounded structural implication validates the guard;
behavior remains a normal Sigma expression evaluated or converted by RSigma.
Unsupported guard proofs are refused rather than approximated.

`observe` uses the same positive candidate on targeted detection matches after
shared Git filters and before **all** operational enforced exceptions. It retains
exception ID/revision and target identities and does not change effective matches
or correlations. Overlapping observations count independently. It is not a
simulation of final correlated alerts.

`enforce` removes only the candidate's targeted detection matches before dependent
correlations. Raw events and unrelated matches remain. Existing correlation keys
and cross-site behavior remain unchanged; no automatic site partition is added.
Exact final-alert counterfactuals require separate correlation evaluation or replay.

## Governance and migration

V2 requires owner, ticket, reason, explicit mode, finite start/end validity, the
Git commit and exact detection IDs. Ownership differs from author/approver identity.
Exception-level environment and pipeline selectors are absent. Deployment `Scope`
still binds tenant, environment and pipeline for authority and audit.

Lookout appends immutable revision bodies and attributed approval/revocation
records. Tenant/team/actor authorization, optimistic generations and idempotency
keys remain in force. Analyst proposals retain their investigation, disposition,
evidence and case revision checks. Migration 6 adds v2 qualification records while
preserving migrations 3 and 5 and their history.

Every v2 manager or analyst proposal requires an exact-body compiler qualification
and a current human-approver grant before activation. Qualification freezes the
compiler/processing/catalogue context; desired packages must match it. The trusted
adapter supplies compilation/test evidence, which is distinct from observation
results or a claim about detection quality. The legacy generic v1 administrative
route retains its original gate; legacy analyst proposals retain their separate
test/human gate.

V1 bodies and packages remain readable with their original selectors and enforce
semantics. V1 consumers refuse v2. A v2 snapshot refuses applicable active legacy
approvals until explicit qualified replacement or revocation; it never omits them
or broadens them by nulling selectors. Exact JSON keys and modes are validated.

## Identity and admission

The package digest covers exact bytes, Git files, scope, context and snapshot.
An active exception must pin the selected Git commit. A changed rule set requires
requalification; targets never silently expand through tags or newly added rules.

Snapshots lease at most 300 seconds. The effective interval ends at the earliest
lease end, future exception start or active exception end. Observe revisions also
participate in that boundary. Lookout checks current generation and validity when
retaining or acknowledging deployments. Revocation reaches disconnected consumers
through replacement or lease expiry; it does not remotely change retained bytes.

`PreparedPackage` exposes the effective AST, original shared-filtered AST,
observation ASTs, exact bytes, identity and validity. Filters are expanded once and
removed from prepared collections. The pure decoder is not a timer. Governed host
APIs enforce admission; ordinary YAML/legacy APIs do not become governed by
accepting a similar-looking rule. Failed refresh cannot extend authorization,
and historical replay requires an explicit authorized policy. The SQL host applies the lease to its start admission and transport deadline;
a request admitted before expiry may finish with its original evidence. See
[governed runner APIs](docs/runner-consumer.md#governed-site-exceptions) for that
policy and retained deployment versioning. Continuous deployed
refresh service qualification is separate from library and owned-engine tests.

See [package construction and validation](docs/registry-package.md) for exact wire
fields, authoring restrictions, budgets and the builder command. ATT&CK references
remain separate [prepared enrichment](docs/attack-detection-strategies.md); tags
are neither approvals nor automatic exception targets.
