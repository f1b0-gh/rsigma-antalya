# Prepared ATT&CK Detection Strategy context

The optional `attack_detection` enricher attaches compact references to ATT&CK
Detection Strategies and Analytics associated with a rule's technique tags. It
prepares an immutable catalogue when the enrichment pipeline is built. Resolving
an alert uses cached technique associations; it does not query the STIX store,
fetch a remote reference, or interpret an Analytic description as executable code.

This is technique-derived context. It does not assert that an Analytic matched,
that a Sigma rule implements all its logic, or that the required telemetry is
available. Author-declared Analytic implementation claims are not supplied by this
enricher. Rule packages and operational exceptions have a separate
[registry contract](../sigma-registry.md); technique tags do not grant exceptions.

## Configure and retain the catalogue

Build the CLI with `stix-enrich`. Importing a bundle through the CLI additionally
requires `taxii-sync`; reference acquisition is a preparation step.

```sh
rsigma taxii store --bundle enterprise-attack.json --store local/attack --allow-custom
rsigma engine attack-catalogue --stix-store local/attack > local/attack-catalogue.json
```

Local bundle import through `taxii store` and disk reloads retain top-level `x_*` properties, including
MITRE strategy links, platforms and deprecation flags. Older store imports could
discard these properties. Reimport the retained original bundle into a new store
with the updated binary before enabling this enricher; reopening an old store
cannot recover discarded data. Generic `type: stix` results from the new store
also contain the retained properties. Hoisted non-`x_*` property extensions have
a separate upstream serialization contract and are outside this repair.

The export command emits JSON with `catalogue_id` and `catalogue`. It refuses a
missing store without creating it. Retain the exported document and the original
reference bundle's URL, revision and byte digest for the alert-retention period.
The export is an inspection document for the selected graph, not a complete STIX
bundle or proof of the original download's authenticity. Metadata references
outside that graph can require the original bundle.

Configure the daemon's enrichment file:

```yaml
enrichers:
  - id: attack_detection_context
    type: attack_detection
    kind: detection
    inject_field: attack_detection
    on_error: skip
```

Start with the retained store, allowing the MITRE custom object types:

```sh
rsigma engine daemon --rules rules/ \
  --stix-store local/attack --stix-store-allow-custom \
  --enrichers enrichers.yml
```

`kind: correlation` applies the same context to correlation rule tags. Several
`attack_detection` entries in one enrichment build share one prepared catalogue.
The existing `type: stix` enricher retains its own generic lookup behavior and
first-technique selection contract.

## Reference and version semantics

The prepared graph follows the directed `detects` relationship from
`x-mitre-detection-strategy` to `attack-pattern`, then the strategy's exact
`x_mitre_analytic_refs`. Analytics retain their descriptions, platforms, declared
log-source/data-component references and mutable elements in the separate
catalogue. Log-source references and mutable elements are optional in the
[MITRE Analytic schema](https://mitre-attack.github.io/attack-data-model/schemas/sdo/analytic.schema/).
Absent fields remain absent; the resolver does not manufacture telemetry or tuning
requirements. Present malformed references fail preparation.

Every unique valid lowercase `attack.tNNNN` or `attack.tNNNN.NNN` tag is resolved
using an exact `mitre-attack` external reference. Tactic and other non-technique
tags are ignored. Parent and sub-techniques are independent: a parent tag does not
inherit a child's strategies. Duplicate technique tags do not duplicate context.
A known technique with no linked strategy has an empty strategy list; unknown
techniques are listed under `unresolved_techniques`.

The alert field has schema `rsigma.attack-context/1`, basis `rule_technique_tags`,
`catalogue_id`, `techniques` and `unresolved_techniques`. Each known technique
contains its exact STIX ID, external ID and modified version, plus strategy and
Analytic references with the same identity fields. Full descriptions and telemetry
are omitted from alerts and retained in the exported catalogue.

The detailed document has schema `rsigma.attack-catalogue/1` and policy
`active-exact-mitre-attack/1`. Its `sha256:` identity covers the compact serialized
document with recursively sorted object keys and objects sorted by STIX ID.
Array order inside retained source objects is preserved. The identity therefore
binds the prepared content, including detailed text; it is not the source bundle's
byte digest. A consumer must resolve the exact recorded identity rather than
substitute a newer catalogue.

## Invalid references and replacement

Revoked/deprecated objects are excluded. A `detects` edge incident to a known
inactive technique or strategy is excluded with it. An active strategy referring
to a missing, inactive or wrong-kind Analytic fails preparation; the same rule
applies to an Analytic's declared data-component references. Duplicate STIX IDs,
ambiguous active external IDs, malformed versions and reversed strategy edges
are errors. This resolver validates the graph it consumes; it is not a complete
replacement for STIX/ATT&CK schema validation.

Catalogue construction must finish before activation. The daemon's existing
atomic enrichment replacement keeps the previous pipeline if a new catalogue
fails to build. A loaded catalogue never observes later store mutations;
reload/restart prepares a new one. Continuous TAXII synchronization is separate.
This preserves the prepared ATT&CK context, not a transaction over every daemon
resource. The shared STIX store is refreshed before pipeline construction; a
generic `type: stix` enricher can observe that refreshed store even when the
new ATT&CK catalogue is refused.

Preparation errors refuse initial startup. Per-alert resolution failures use the
configured `on_error` policy: `skip` preserves the alert without this enrichment,
`null` injects null, and `drop` removes the result. Error types preserve the store
or serialization cause supplied by their dependency.

## Resource and performance contract

Preparation admits at most 32,768 source objects and 64 MiB of serialized source
content. The retained catalogue and prepared reference caches have separate
64 MiB admission budgets. Individual prepared contexts and combined alert context
are bounded by 256 KiB. Resolution accepts at most 128 input tags and 32 distinct
valid technique tags. Oversized context is refused rather than truncated; cached
reference sizes are checked before cloning strategy or alert expansions.

These limits describe admitted serialized content. They do not bound the upstream
store's full-query materialization, already decoded caller input, allocator
metadata, or total process RSS. A replacement can temporarily coexist with the
previous catalogue. Catalogue export and preparation belong outside the event
processing clock; enabled lookup and output serialization belong inside it.

No store handle is retained by `AttackCatalogue`, so per-alert lookup cannot scan
or refresh that store. Disabling this enricher adds no catalogue construction or
alert field. Performance qualification must still measure the enabled route and
compare the final binary's disabled HTTP route against its reference; structural
separation alone is not a measured throughput guarantee.
