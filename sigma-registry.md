# Sigma registry, ATT&CK references and pipeline exceptions

This document describes the proposed registry architecture for this integration.
It records the design discussed for Git-managed rules, MITRE Detection Strategies
and pipeline-specific exceptions. It does not describe an implemented registry
service or an already deployed GitLab/Lookout integration.

## Existing components

RSigma parses, validates and evaluates Sigma rules. This repository also supplies
the Antalya SQL backend and a runner with explicit deployment, source and
completion contracts. Supported Sigma Filters are applied before mapping,
qualification and deployment; see [rule support](docs/rule-support.md).

The [rule quality driver](docs/rule-quality.md) already runs `lint`, `validate`,
`test` and `coverage`, with an opt-in GitLab job template. Its coverage gate checks
technique tags against a target list. It does not establish implementation of an
ATT&CK Analytic or detection of every behavior described by a technique.

The optional daemon STIX enricher resolves an exact technique reference from the
first technique tag. The separate [prepared ATT&CK enricher](docs/attack-detection-strategies.md)
resolves Detection Strategy/Analytic context across valid technique tags, with
compact alert references and a separately exportable catalogue. A shared registry
package, author-declared Analytic mappings, Git provenance in alert envelopes and
pipeline exception lifecycle management remain proposed work.

## Architecture

A Git repository contains the rule sources and their tests. CI produces an
immutable package for an explicit deployment scope. RSigma prepares and loads
that package; alerts carry references to the exact deployed content. A consumer
such as Lookout can resolve the detailed rule and ATT&CK context separately.

```mermaid
flowchart LR
    G[Git: rules, tests, pipeline exceptions] --> C[CI: validate and qualify]
    M[Versioned ATT&CK catalogue] --> C
    C --> P[Immutable rule package and manifest]
    P --> R[RSigma: prepare and activate]
    R --> A[Alerts with deployment and rule references]
    A --> L[Consumer: Lookout integration]
    P --> L
    M --> L
```

Git access, reference acquisition and package construction belong to preparation
and deployment. Processing an event must not require a Git fetch, a MITRE request
or a scan of the complete reference catalogue. An unavailable Git service does
not change an already activated package.

The registry supplies detection content. The host retains scheduling, durable
progress, retries, source retention and publication responsibilities described in
the [runner consumer contract](docs/runner-consumer.md). PostgreSQL is the intended
alert destination; qualification of that delivery path is deferred until the
Lookout integration is available.

## Rule repository

The following layout is illustrative, not an accepted configuration schema:

```text
rules/                          # Shared Sigma detection and correlation rules
tests/                          # Positive, negative and correlation examples
pipelines/<pipeline-id>/
  selection.yml                 # Explicit rule selection and processing profile
  exceptions/                   # Exceptions scoped to this pipeline
  tests/                        # Scope, exception and effective-rule examples
attack/                         # Catalogue pins and declared rule/Analytic mappings
```

Keep shared rules separate from environment exceptions. Imported upstream rules
retain their source revision and content hashes. An upstream update, a local rule
change and an exception change are independently visible in Git history.

A branch or tag can select a candidate for CI, but an activated package must bind
an immutable commit and the exact files used. A commit label alone does not prove
that package bytes came from that commit: the builder must verify the input file
inventory, including any transformations. Uncommitted or externally supplied
inputs need their own explicit provenance rather than being attributed to HEAD.

## MITRE Detection Strategies and Analytics

The ATT&CK reference graph connects three distinct concepts:

| Object | Role in the registry |
|---|---|
| Technique or sub-technique (`T…`, `attack-pattern`) | Behavior associated with the rule |
| Detection Strategy (`DET…`, `x-mitre-detection-strategy`) | High-level detection approach linked to a technique by a `detects` relationship |
| Analytic (`AN…`, `x-mitre-analytic`) | Platform-specific detection guidance, log-source references and mutable elements |

Strategies reference Analytics through `x_mitre_analytic_refs`. Analytics reference
data components through their log-source entries, which also retain log names and
channels. For example, the examined reference links `T1059.001` to `DET0455`, then
to `AN1252`, with PowerShell and Sysmon telemetry requirements. These relationships
come from the [official ATT&CK data model](https://mitre-attack.github.io/attack-data-model/docs/principles/attack-detections/).

Two associations must remain distinct:

- **Technique-derived context:** the rule has a technique tag, so the registry
  can present related Strategies and Analytics as useful reference material.
- **Declared Analytic implementation:** the rule author explicitly maps a rule
  to an Analytic, with supporting tests, platform constraints and telemetry
  requirements. This is a claim to qualify, not a consequence of the technique tag.

The registry must not automatically interpret descriptive Analytics as executable
Sigma, label a related Analytic as having matched, or equate declared coverage with
complete detection capability. Exceptions and unavailable telemetry can reduce
effective coverage even when the base rule remains tagged.

Build a versioned catalogue once, then resolve each selected rule's associations
during preparation. Share the catalogue across rules and compatible deployments.
Use exact STIX IDs, producer-scoped external IDs and relationship direction;
never substitute a parent technique, child technique or similarly named object.
Retain object versions and the original catalogue's provenance. Descriptions are
optional on Strategies; the examined Strategies omit them while Analytics carry
the detailed detection guidance.

Exclude revoked/deprecated objects according to an explicit catalogue policy.
Distinguish an unknown technique from a known technique with no linked strategy.
Malformed or missing required references, ambiguous active identities and resource
limit violations must produce explicit qualification failures. A failed catalogue
replacement must leave the previously active deployment intact.

## Packages and activation

The package manifest should bind:

- Repository identity, immutable commit, paths and input file hashes.
- Stable rule IDs, original rule hashes and effective rule hashes.
- Pipeline identity, rule selection, processing mappings and exception-set hash.
- Tenant scope when applicable; scope must come from the deployment contract.
- ATT&CK catalogue identity and digest, association policy and declared mappings.
- RSigma/backend revision, build features and semantic configuration.
- Validation results and the package's content identity.

The manifest format, canonical hashing rules and artifact transport are not defined
by this document. They must be versioned before implementation. Retain packages
and catalogues for the alert/replay retention period; references become unusable
if their historical targets are discarded.

CI should reuse the existing four quality gates and add checks for reference
integrity, declared Analytic mappings, effective pipeline rules and exceptions.
Both the base rules and each selected effective configuration need tests. Native
and SQL execution profiles retain their own support/refusal gates.

A package is not an authorization to execute arbitrary SQL. Final runner
preparation still binds actual source contracts, mappings, tenant, snapshots,
windows, settings and host authority. Preserve the complete prepared query and
its deployment identity, as required by the existing runner contract.

Prepare a replacement completely before activation. Invalid rules, exceptions or
reference updates must not partially replace a working deployment. A rollback
selects a retained package; it does not automatically make old correlation state
compatible. Apply existing semantic/state compatibility checks and explicitly
rebuild or replay affected state when required.

## Pipeline-specific exceptions

Here, a pipeline is an explicitly identified ingestion/deployment scope. It is
distinct from a Sigma processing-pipeline file that transforms field names or
conditions. Retain both the scope identity and the processing configuration hash.

An exception is a separately versioned policy applied to explicitly selected rules
within a deployment scope. Its proposed metadata includes a stable exception ID,
target rule IDs, pipeline scope, optional tenant scope, reason, owner, effect,
applicability period and tests. The precise schema and expiry policy remain open.

For this registry, exception targets should be explicit and nonempty. This is a
stricter registry policy than the current Sigma Filter semantics: an omitted
target, `rules: any` or `rules: []` applies to every compatible detection rule.
Do not silently reinterpret those existing forms as a single-rule exception.

Two effects need different implementation contracts:

| Effect | Detection and correlation behavior | Required evidence |
|---|---|---|
| Rule input exclusion | An otherwise matching event does not contribute to the targeted detection; dependent correlations can change | Effective predicate, affected dependencies and correlation tests |
| Alert visibility suppression | Detection and correlation evaluation retain the event; a later policy suppresses publication of a selected alert | Retained decision with exception identity and verified preservation of correlation contributions |

Input exclusion must not remove the event from unrelated rules or another
pipeline. Visibility suppression must occur after the relevant correlation state
updates; it must not accidentally reuse an input filter. Neither policy is the
same as the engine's repeated-correlation-alert suppression controls.

For example, excluding an approved administrative command from one detection can
remove a contribution to a downstream event-count rule. Suppressing publication
of its standalone alert should preserve that contribution. Tests must demonstrate
the chosen behavior rather than only counting the remaining visible alerts.

Every exception changes the effective deployment identity even if the shared
Sigma source is unchanged. The same rule in pipeline A with an exception and
pipeline B without it produces distinct effective configurations. An expired
exception must not remain effective indefinitely because a cached package was
never refreshed. The host's expiry clock, transition/reload mechanism and behavior
for historical replay need an explicit contract before activation is implemented.

## Alert references and inspection

Prefer compact references in each alert: deployment/package identity, stable rule
ID, effective rule hash, applicable exception-set identity, catalogue identity and
relevant ATT&CK IDs. A rule-source link resolves to the immutable commit and path,
not to a moving branch. Preserve original event and contribution identities.

Full descriptions, telemetry requirements, tests and declaration evidence belong
in the versioned package/catalogue and a detailed inspection or export interface.
This avoids repeating the same reference documents in every alert. The consumer
must be able to retrieve the exact retained version. If it cannot, report missing
context explicitly rather than substituting the newest catalogue.

Suppressed results need an accounting decision that distinguishes policy
suppression from an event that was never evaluated or an alert that failed to
publish. Its storage and destination policy belong to the host integration;
query completion alone does not establish external delivery.

## Performance and qualification

Charge catalogue construction, rule association and compilation to preparation.
The per-alert path should use prepared references without network access or
whole-catalogue traversal. Bound admitted catalogue size, rule associations and
output expansion, and check output budgets before allocating expanded context.
Do not describe a result limit as a bound on an upstream store's full scan or
temporary allocation.

Measure disabled behavior, preparation/startup cost, enabled lookup cost, output
bytes, CPU, memory and throughput through completed output. Verify complete
results on every measured route. Performance acceptance of the current fixes
does not qualify the proposed registry. The prepared ATT&CK enricher has its own
startup, cached-resolution and output-size qualification boundary.

Acceptance must include pipeline isolation, positive and negative exception
examples, dependent correlations, declared/reference-only coverage distinctions,
reference integrity, failed-reload retention, rollback compatibility, replay and
expiry behavior. These are proposed gates; this document does not claim they have
been implemented or passed.

## Decisions still required

The rule repository location/provider and access method, package storage and
retention, manifest schema, detailed inspection interface, declared Analytic
mapping syntax, exception effects and expiry semantics remain to be specified.
Continuous deployment and PostgreSQL delivery will be qualified with the host
integration when Lookout is available. The registry must preserve the existing
boundary between detection execution and host orchestration.
