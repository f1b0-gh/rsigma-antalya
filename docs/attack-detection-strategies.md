# Prepared ATT&CK Detection Strategy context

The daemon's optional `attack_detection` enricher adds compact ATT&CK Detection
Strategy and Analytic references to alerts. It uses the emitting rule's exact
technique tags and a catalogue prepared when the pipeline starts or reloads.
The references describe technique associations. A claim that a rule implements
a particular Analytic requires separate provenance. [Rule registry](../sigma-registry.md)

## Configure and retain the catalogue

Build the daemon with `stix-enrich` and the bundle import CLI with `taxii-sync`.
Import a retained Enterprise ATT&CK STIX bundle with custom types enabled, then
export the catalogue for consumers of the alerts.

```sh
rsigma taxii store --bundle enterprise-attack.json --store local/attack --allow-custom
rsigma engine attack-catalogue --stix-store local/attack > local/attack-catalogue.json
```

The export contains `catalogue_id` and `catalogue`. Retain it with the original
bundle's URL, revision and byte digest for the alert-retention period. The CLI
refuses a missing store. If a store was imported by an older binary that
discarded top-level `x_*` properties, reimport the original bundle into a fresh
store to recover MITRE links, platforms and deprecation flags.

Save the following as `enrichers.yml` and start the daemon with the same store.

```yaml
enrichers:
  - id: attack_detection_context
    type: attack_detection
    kind: detection
    inject_field: attack_detection
    on_error: skip
```

```sh
rsigma engine daemon --rules rules/ \
  --stix-store local/attack --stix-store-allow-custom \
  --enrichers enrichers.yml
```

Use `kind: correlation` for correlation rule tags. All `attack_detection`
entries in the pipeline share one prepared catalogue. Generic `type: stix`
entries perform their own store lookups.

## Reference and version semantics

The resolver follows the directed `detects` edge from an active
`x-mitre-detection-strategy` to an `attack-pattern` and the strategy's exact
`x_mitre_analytic_refs`. It resolves each unique lowercase `attack.tNNNN` or
`attack.tNNNN.NNN` tag against the exact `mitre-attack` external ID. Parent
and sub-techniques resolve independently. Tactic tags are ignored.

| Document | Contents |
|---|---|
| Alert (`rsigma.attack-context/1`) | Basis `rule_technique_tags`, catalogue ID, resolved techniques and unresolved technique IDs. Each technique, strategy and Analytic reference carries its STIX ID, external ID and modified version. A known technique with no linked strategies has an empty list. |
| Export (`rsigma.attack-catalogue/1`) | The prepared graph under policy `active-exact-mitre-attack/1`, including descriptions, platforms and any declared log sources, data components or mutable elements. Optional fields retain their absence. |

The `sha256:` catalogue ID covers the serialized document with recursively
sorted object keys and objects sorted by STIX ID. Array order inside retained
source objects is preserved. Resolve the exact ID recorded on the alert.
The source bundle's byte digest identifies the original input separately.

## Invalid references and replacement

Preparation excludes revoked/deprecated objects and incident `detects` edges.
Duplicate STIX IDs, ambiguous active external IDs, malformed versions, reversed
edges, and missing, inactive or wrong-kind referenced Analytics or data components
fail the build. Initial preparation failures refuse startup. On reload the
previous prepared enrichment pipeline stays active. The shared STIX store can
already have refreshed, which matters for generic `stix` entries.

Per-alert failures follow `on_error`. `skip` emits the alert without this field,
`null` injects null and `drop` drops the result. Resolution consults the prepared
catalogue in memory. A later change to the store requires a reload or restart
to change the ATT&CK context.

## Resource and performance contract

Preparation accepts at most 32,768 source objects and 64 MiB of serialized source
content. The retained catalogue and reference caches have separate 64 MiB budgets.
A prepared context and the combined alert context each have a 256 KiB limit.
Resolution accepts 128 input tags and 32 distinct valid technique tags.
Oversized contexts are refused.

These are serialized-size limits. Process memory also includes the source store,
decoded objects and any old catalogue held during reload. Per-alert timing
includes cached lookup and output serialization. Bundle import, catalogue export
and preparation have separate costs. Paired enabled-route throughput remains
unqualified.
