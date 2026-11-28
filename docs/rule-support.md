# Qualified rule support and limits

Support applies to the pinned Antalya integration and its admitted data/source
profiles. Parsing a rule is insufficient: schema qualification, conversion,
source admission and runtime guards must also pass. Unsupported or ambiguous
inputs are refused.

**`value_count` is approximate by default** (`distinct_mode=hll`). Select
`distinct_mode=exact` for strict cardinality decisions and differential tests.
Estimation can change dependent alerts, suppression and reset; confirmation
requires exact replay of the complete retained source/window and dependency graph.
See the [cardinality policy](optimizations.md#distinct-cardinality-policy).

| Area | Supported behavior | Main condition |
| --- | --- | --- |
| Detection | Boolean/count selectors, scalar and array predicates, numeric comparisons, wildcards, regex, CIDR and field references | Declared types and presence; modifier/regex bounds apply |
| Nested data | Objects, recursive arrays, tuples, unions, indexed paths and same-member scopes | JSON-text or tagged contracts; quantified scopes require Sigma 3 |
| Whole-event keywords | Recursive string/numeric values, lists, negation and Unicode matching | Qualified JSON-text, tagged or declared native fields; raw flat/native JSON parity is restricted |
| Correlations | Event count, value count, sum, average, median, percentile, temporal and ordered temporal | Declared dependencies, valid scalar keys and bounded state |
| Windows | Sliding, tumbling and exact gap/span sessions | Explicit clocks and sufficient retained history |
| Chains | All eight correlation kinds, child metrics, original-event fields and contribution evidence | Fixed event-time replay, complete history and bounded graphs |
| Output | Checkpoint aggregates or per-trigger alerts with optional original evidence | Select `correlation_events` for transient alerts; detection `include_event` does not enable correlation evidence |
| Filters | Sigma Filters applied before mapping and qualification | Compatible targets/logsource/version/taxonomy; invalid targets and runtime overrides refuse deployment |

Filter targets omitted, `rules: any` and `rules: []` intentionally apply to all
compatible detections. Temporal any/all/N selectors are an RSigma extension;
ordered correlations still require the full declared sequence.
See [backend semantics](clickhouse.md) and [filter qualification](../rsigma-data/README.md#sigma-filters).

## Data and source boundaries

- **Preserve values and presence.** Missing, explicit null, empty strings and
  empty arrays need a faithful JSON-text/tagged contract or appropriate flat
  state metadata. Mappings do not silently cast values or collapse arrays.
  Cased field references compare without type coercion; structured equality
  preserves array order and nested types.
- **Keep numeric semantics explicit.** Integer detection comparisons retain
  Int64/UInt64 precision; numeric aggregates use floating-point arithmetic.
  Distinct counting excludes missing/container values but includes whole-field
  null, which shares its canonical key with the string `"null"`.
- **Qualify physical sources.** Hot tables and explicit Iceberg snapshots require
  authoritative schema metadata, stable event identity and retained source
  provenance. ECSpect adapters additionally require original SDK admission and
  the matching descriptor/contract binding.
- **Respect budgets.** Payload size, nesting, array membership and projection
  limits are checked; exceeding them refuses execution. Displayed fields must be
  declared and are interpreted as literal mapped names or canonical paths.

Storage formats, presence encodings and shape limits are specified in the
[data contract](../rsigma-data/README.md). ECSpect layouts and restoration
requirements are detailed in the [runner's data gate](../rsigma-antalya-runner/README.md#optional-data-contract-gate).

## Correlation boundaries

Replay needs a fixed cutoff, stable ordering and complete source history.
Physical SQL clocks retain signed microseconds; evaluator-compatible logical
clocks and the production daemon use whole seconds. Nanosecond event clocks that
cannot be represented exactly in microseconds are refused.

Chains and sessions have independent graph, group and history limits.
Sessions reread history from a retained origin; there is no persisted incremental
session state. Publication requires a checked initial boundary and an explicit
allowed-lateness policy. Later arrivals require a separately identified correction.
Floating-point reductions also require an unambiguous order or proof that ties
cannot change the result.

Finite event-time replay does not establish general arrival-order daemon parity.
The host owns scheduling, checkpoints, retries and durable alert publication.
Use the [scheduled replay contract](execution-contract.md#scheduled-event-time-replay),
[chain limits](clickhouse.md#chained-correlations) and
[current execution issues](known-issues.md) for their precise boundaries.

## Evidence and performance

The [execution matrix](../tests/sigma-execution/README.md) checks independent
expected results against the pinned evaluator and actual Antalya SQL in exact
distinct mode. Guard tests verify refusals; runner tests separately cover
transport, authorization and retained sources. These are bounded qualifications,
not universal Sigma coverage or production throughput guarantees.

[Performance measurements](performance.md) have separate workload, resource and
result contracts. Unsupported or mismatching routes are excluded from timing
comparisons. Compilation, query completion and downstream publication are
different boundaries; query success alone does not prove alert delivery.

## What SQL cannot recover

SQL cannot restore distinctions erased during ingestion, discarded array members
or event order, rounded numbers, or expired source history. Preserve the originals
or ingest them again with a faithful contract. A finite snapshot cannot predict
future arrivals, and an insert-block materialized view cannot supply cross-block
history by itself.

These are input and lifecycle constraints. Antalya SQL remains the execution
target; the Rust evaluator is a differential oracle, not an automatic fallback.
