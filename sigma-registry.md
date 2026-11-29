# Sigma rules and exception registry

A trusted builder combines rule files from a pinned Git commit with a
tenant exception snapshot from Lookout PostgreSQL. The SQL and native hosts admit
the resulting immutable V1 package under their own scope and compilation context.

| Owner | Responsibility |
| --- | --- |
| Rule repository | Version detections, correlations, shared Sigma filters and tests. |
| Lookout Store | Retain proposals, qualification, attributed approval/revocation decisions, generations and deployment receipts. |
| Normalizr | Derive the trusted `ecspect.target.ingestion_site.id` from the admitted route and preserve it through replay. |
| `scripts/registry.py` and `rsigma-data::registry` | Build exact package bytes and validate scope, compilation context, lease and effective/observation rule collections. |
| Governed runner and Detectr | Apply site-qualified rules within their execution admission bounds. |
| Pipelinr | Retain input, refresh deployments, orchestrate work and deliver alerts. |

## Predicate semantics

An exception targets explicit detection IDs and one approved Sigma candidate.

```text
candidate = positive_exact_site_guard AND approved_behavior
observed_input = detection_after_shared_Git_filters AND candidate
effective_detection = detection_after_shared_Git_filters AND NOT(union_of_enforced_candidates)
```

Every candidate branch must imply an exact `site.id|cased` match. Missing, null,
empty or differently cased values grant no exception. Observations count targeted
inputs before operational exclusions. Overlapping observations count independently.
Enforcement removes targeted matches before dependent correlations while
preserving raw events and group keys. Estimating changes to final correlation
alerts requires separate evaluation. [Filter example and guard rules](docs/registry-package.md#wire-format-and-authoring-policy)

## Governance

Each revision names its owner, ticket, reason, mode, validity, rule commit and
detection IDs. Lookout records author and approver separately, with optimistic
generations and idempotency keys. Activation requires qualification of the exact
body in the deployed compiler, processing and catalogue context and a current
human-approver grant. Exceptions are tenant-specific. Deployment scope also
includes environment and pipeline. Rule updates require requalification. Tags
and ATT&CK enrichment confer no exception authority. [ATT&CK enrichment](docs/attack-detection-strategies.md)

## Identity and admission

The package ID covers the exact serialized bytes. Snapshots lease up to 300
seconds. Admission ends at the earliest lease end, future exception start or
active exception end. Revocation reaches disconnected consumers on replacement
or expiry. Hosts must explicitly authorize historical replay and represent failed
refresh without extending the old lease. [Build and decode](docs/registry-package.md) ·
[SQL admission](docs/runner-consumer.md#governed-site-exceptions) · [Host recovery](docs/continuous-host.md)

The local lifecycle fixture exercises trusted-site normalization, qualification,
approval, LO execution and destination recovery using PostgreSQL, Antalya and
the selected PostgreSQL or Elasticsearch destination. [Run the fixture](tests/registry-lifecycle/README.md)
