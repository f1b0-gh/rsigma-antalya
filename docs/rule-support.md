# Qualified rule support and limits

This describes the supported Antalya integration, not universal Sigma compliance.
A parsed rule is executable only after its schema, conversion, source and runtime
checks succeed. Unsupported or ambiguous cases are refused. `value_count` uses
explicitly marked HLL estimation by default; select `distinct_mode=exact` for
strict cardinality comparisons. See the [cardinality policy](optimizations.md#distinct-cardinality-policy).

| Area | Supported behavior | Conditions and limits |
| --- | --- | --- |
| Detection | Boolean conditions, selection counts, scalar predicates, lists, scalar arrays, numeric comparisons, wildcards, regex and CIDR | Backend modifier and regex resource bounds; field references support nullable scalars and declared native scalar arrays when presence is preserved |
| Nested events | Typed objects and scalar/object arrays; same-member scopes, nested conditions, positive/negative positions | Version 2 canonical JSON String or version 3 tagged JSON contract; Sigma 3 for `[any]`, `[all]`, `[all_or_empty]`, `[none]`; root-referenced scalar/structured `fieldref` inside scopes; implicit key traversal through arrays |
| Whole-event keywords | Recursive string/numeric leaves, independent values, Unicode casing, wildcard search, lists and negation | JSON-text, tagged JSON or declared native scalar/array columns; qualified search excludes undeclared fields and physical metadata; raw flat/native JSON semantics remain restricted |
| Displayed fields | Literal mapped columns or canonical paths | Names resembling SQL expressions, aliases or `*` are treated literally; each displayed field must be declared |
| Presence | Missing, explicit null, empty string and empty array remain distinguishable | JSON-text/tagged payload or explicit UInt8 state column; legacy SQL NULL cannot recover a lost distinction |
| Ordinary correlations | Event count, value count, sum, average, median, percentile, temporal and ordered temporal | Declared detection dependencies, scalar keys with explicit container exclusion, thresholds, boolean expressions and any/all/N selectors over declared references; undeclared references remain errors |
| Windows | Sliding, tumbling and exact gap/span sessions | Explicit clocks for deterministic replay; no approximate sessions in qualification; numeric/session row validity and bounded state are checked during execution |
| Chains | Mixed-depth inputs, per-node groups and aliases, all eight correlation kinds as intermediates and roots; child metrics and original-event fields; contribution evidence | Fixed event-time replay, complete source history and bounded graph/state; original tuples stay within one event; arbitrary late-arrival parity remains unqualified |
| Scheduled sessions | Complete sessions published in exactly their closure interval; restart/backfill preserves source/window identity | Fixed retained history origin, initial observed quiet gap, allowed-lateness policy and frozen source; hot-copy and Iceberg plans retain the same history |
| Filters | Validated upstream Sigma Filters before mapping, qualification and deployment | Stable ID/name targets, compatible logsource/version/taxonomy, bounded expansion; invalid targets/conditions, namespace collisions and runtime overrides are rejected |

An omitted filter target, `rules: any` or `rules: []` retains upstream semantics:
apply to all compatible detection rules. Non-string targets and mixed-type lists
are rejected; an empty list is an intentional wildcard, not a malformed target.

## Data and source boundaries

Explicit source column mappings allow hot and Iceberg inputs to use different
physical names while presenting the same typed contract. Original metadata and
mappings are retained together; restored scans reproduce the selection. Mapping
performs no implicit casts and preserves ECSpect publication identity.
The retained `ecspect.parquet.v1` layout uses `Projection::compile_contract`.
The Rust SDK's `ecspect-native-typed-v1` layout uses
`Projection::compile_native_contract`: Parquet detection/count execution and
manifest restoration are tested for tagged, JSON-text and flat outputs. Native
hot-copy preserves canonical rows through receipt recovery. Native Iceberg
tests cover eight detection/count rules, original-field chains and per-trigger
traces on two snapshots with hot/cold overlap.
Both layouts require original SDK admission and retained provenance; SQL cannot restore list validity erased by
the analytical reader. The following sidecar restrictions concern the retained
`ecspect.parquet.v1` layout.
Contract-aware ECSpect scalar and homogeneous scalar-array projections decode
SDK presence sidecars and check physical types before conversion, including
indexed null markers for array elements. Version 3 tagged projections also
reconstruct declared objects and lists of objects, keeping typed numbers and
nested presence through source overlap and restoration. Dictionary and mixed-object
keys can be selected by the contract, including paths through dynamic keys;
missing keys and null entries remain distinct. Positional tuple descriptors
support fixed slots, short values and homogeneous tails under a fixed-length
canonical tuple contract or a compatible homogeneous array contract. Physical
lists can also supply canonical tuples when their length matches exactly.
Conversions preserve nested lists and null positions, reject hidden payload in
unused slots, and enforce physical types even when values are absent.
Retained scalar/list wrappers preserve per-event cardinality under
`scalar_or_array` contracts, including nested objects and lists. Scalar-only
and array-only contracts refuse values with the other cardinality; singleton
lists are not collapsed. Physical scalars, lists and tuples can also supply a
compatible `scalar_or_array` field. Original scalar pointers and indexed list
pointers remain distinct; contradictory markers and invalid wrapper lengths
are rejected.
The retained SDK fixtures cover Parquet payload equality, rules, counts, source
restoration, corrupt input and budget/type guards, plus Iceberg snapshots
with hot/cold overlap and independent appended occurrences. Retained numeric
fields support `number` and checked signed/unsigned integer contracts.
Unsigned values within Int64 range use the canonical signed Number tag; larger
values retain UInt64. Float64 retains its bits, including negative zero.
Out-of-range integer mappings and implicit string/float coercions are refused.
Compact and tagged variants reconstruct original values before union probing.
Arm hashes, inactive payloads and sidecars are validated. An ambiguous original
value is refused even if the SDK chose one physical arm. This reconstruction
also supports dictionaries and mixed objects; it requires supported layouts
throughout the retained document. Typed trees support direct storage and shared
fragment pools, with exact scalar types, reordered/sparse node IDs, validated
ownership and contiguous array positions. Each pooled fragment must be referenced
once at its original occurrence pointer; unused fragments and hidden payloads
are refused. Canonical validation of the reconstructed whole document has a
depth-32 limit, independently of the SDK's depth-64 tree admission.
Retained `timestamp_ns` wrappers validate the exact signed nanosecond instant
against the original RFC3339 string. Rules see the unchanged string, including
its offset and fractional spelling. Scalar/list fields, variants and scalar/list
wrappers are supported. An event clock must be exactly representable in signed
microseconds; sub-microsecond clocks are refused. The retained SDK refuses native
Iceberg export of these wrappers; String timestamp layouts remain portable.

Version 2 JSON text requires a physical nonnullable `String` payload. Recursive
contracts are bounded to depth 10, 1024 shape nodes, 64 properties per object,
4096 members per array and a 1 MiB payload. Projection has a cumulative 4 MiB
structural/output budget, including declared-but-absent nested cells. Oversized
integer tokens, duplicate JSON keys and implicit scalar coercions are rejected.
JSON profiles also accept `type: number` and `scalar_or_array: true`, preserving
numeric categories and per-event cardinality. Explicit `type: array` / `items`
shapes preserve nested arrays and their null states. `type: tuple` / `elements`
declares fixed-length heterogeneous arrays (up to 64 required positions, each
with its own type and nullability). JSON-text/tagged SQL ingestion and decoding
preserve their positions; these contracts also support implicit member paths
and quantified scopes. General `type: union` / `alternatives` shapes accept
2–16 declared alternatives, requiring exactly one match on the original value.
Nested variants preserve their selected type through tagged storage; no-match
and ambiguous inputs fail explicitly. Probing charges every visited alternative
node against the shared projection budget. Sigma 3 supports chained
signed indices and indexed prefixes before a quantified scope. Flat storage
remains fixed-typed. The retained `ecspect.parquet.v1` sidecar adapter also
accepts recursive array contracts: controlled physical-row tests cover payloads,
detections, correlations, restoration, nested markers, physical types and
per-array/cumulative projection budgets. This projection budget covers selected
canonical values; original SDK admission remains required for the whole document.
Native SDK fixtures admit and roundtrip recursive arrays through a declared opaque
JSON field. Separate contracts interpret the same matrices as recursive arrays
or declared unions of positional tuples, including absent, null and empty values.
JSON-text and tagged projection tests compare payloads and rule results with the
original events after restoration. Tagged projections of the same immutable
Parquet files are qualified on two Iceberg snapshots, with restored bindings and
hot/cold overlap. This qualifies
the native opaque-JSON representation; it does not introduce a separate SDK
physical encoding for typed lists of lists.
Implicit paths preserve encounter order, duplicates and terminal array nesting:
zero hits mean missing, one hit retains its value, several hits form an array.
Within a member scope, lookup returns the first hit, matching the evaluator.
Scalar predicates recurse through arrays; exact field references preserve their
structure. Path and scalar walks enforce 64 steps, 65,536 visited nodes and
4096 members per array. Exceeding these budgets fails the query explicitly.

Flat state columns encode 0=missing, 1=null, 2=value and must all have exact UInt8
metadata, including unused declared state columns. Invalid codes and inconsistent
state/value rows fail execution. Fields without state metadata keep legacy
presence restrictions only where both missing and null are possible. Required
nullable fields support `exists`; optional nonnullable fields support distinct
counts without extra state.

Version 3 tagged JSON supports the declared nested shapes with explicit types,
presence states and Float64 bit patterns. Hot `JSON` and Iceberg `String` carriers
share a contract; SQL decodes them before source deduplication and rule evaluation.
The same shape/array limits apply, with a 1 MiB encoded payload limit. Export the
encoded payload as UTF8 Parquet text for Iceberg. Natural JSON that has already
lost null/missing distinctions or numeric precision requires re-ingestion from
original events. See [tagged storage](../rsigma-data/README.md#version-3-tagged-native-json).

Numeric detection predicates preserve integer-first parsing and exact Int64/UInt64
comparisons, including against typed floating values. Decimal strings preserve
signed underflow and overflow; invalid strings do not match, and NaN satisfies
no comparison. Floating rule literals use the evaluator's epsilon equality and
are rendered by their bits, including parsed infinities/NaN. Numeric lists keep
integer and float literals separate; `all` may match distinct array members.
Unsigned rule constants and event values through UInt64::MAX remain exact,
including mixed signed/unsigned lists, distinct keys and retained original fields.
Numeric aggregates still use the evaluator's floating-point arithmetic.
JSON-text and declared-native whole-event keywords separately preserve serde JSON
numeric spelling; raw flat-column and native-JSON keyword parity remains unqualified.

Plain case-insensitive field predicates preserve Unicode lowercase semantics,
including contextual Greek sigma and combining marks introduced by dotted I.
Wildcard patterns use the evaluator's distinct Unicode regex case-fold semantics.
These guarantees are qualified on the pinned engine. Wildcards retain a compact
SQL representation; explicit `re` patterns keep their separate translation limits.

`value_count` defaults to hybrid-HLL estimation (`distinct_mode=hll`). Strict
cardinality comparisons against the evaluator use `distinct_mode=exact`.
Estimation preserves the following key rules but can change threshold decisions,
including dependent alerts and suppression/reset trajectories. Estimated outputs
are marked; confirmation requires full exact replay of the retained source/window.
See [cardinality guarantees](optimizations.md#distinct-cardinality-policy).

Grouping excludes missing, null and container values. Distinct counts exclude
missing and container values, but include a whole-field null as the key `null`.
The string `"null"` shares that key. These semantics apply to JSON-text
objects/arrays and qualified native arrays; containers are never flattened into
member keys. Composite counts exclude a row if any component has no scalar key
and use UTF-8 byte-length prefixes to preserve boundaries even when strings
contain separators. Exact sessions retain these exclusions while preserving every
detection as evidence and a possible state-reset trigger.

Qualified scans support retained hot tables and explicit Iceberg snapshots.
They require authoritative metadata, stable event identity and source retention.
JSON-text payloads require String carriers; tagged payloads accept JSON or String.
Qualified flat sources require matching output types after declared column
mappings. Contract-aware ECSpect scans require `Projection::compile_contract` and the
original descriptor/contract binding; legacy scalar projections remain outside
the data-contract scan gate. No source check can restore information already
lost by ingestion.

Scoped `fieldref` reads the left operand from the current array member and the
right operand from the event root. The raw JSON-text backend preserves missing
versus null and scalar types for cased equality. Qualified native columns use
the same comparison semantics. Exact default comparisons use evaluator scalar
text with lowercasing; `cased` compares values without coercing types.
Explicit null equals explicit null, but missing never equals null or missing.
For native fields that can be both missing and null, state metadata is required.
Comparisons follow the evaluator's value model: UInt64 values through Int64::MAX
are signed integers; larger UInt64 values retain their unsigned type and exact
bits. Cased equality distinguishes those values from floating-point numbers.
JSON-text exact references also compare arrays and objects:
array order and length matter, object key order does not, and nested values retain
their types and case even without `cased`. A container never equals a scalar.
The comparison reads original JSON tokens so `1` and `1.0` remain distinct inside
structures. It rejects duplicate keys, more than ten descendant levels, more than
65,536 paired nodes, or arrays exceeding 4096 members. These are implementation
budgets, not SQL expressibility limits. Qualified native scalar arrays use the
same exact member semantics, with state columns preserving whole-field null and
absence when required. String operations (`contains`, `startswith`, `endswith`)
visit left-array members, recursively for JSON-text arrays. They compare scalar
text against a scalar right operand; objects, null and a right-hand container
do not match. JSON-text array string operations enforce the same depth, node and
array budgets without accepting an earlier match as a partial result. Native
JSON field-reference containers require the tagged adapter; natural JSON alone
does not establish the required type and presence fidelity.
The raw JSON-text converter also compares arrays directly nested within arrays;
qualified contracts retain their declared scalar-array and object-array shapes.

Temporal selectors (`1 of them`, `all of rule_*`, `N of ...`) are an RSigma
extension implemented consistently in this patch's evaluator and SQL backend.
They count rule presence rather than event multiplicity. In chains, alternate
child ID/name references count once. Empty selections
are false; `them` and ordinary patterns exclude names beginning with `_` unless
the pattern explicitly begins with `_`, as in detection selectors. Ordered
correlations still require the full declared sequence. Do not assume these
extended string conditions are portable to all Sigma backends; the
[Sigma correlation specification](https://github.com/SigmaHQ/sigma-specification/blob/main/specification/sigma-correlation-rules-specification.md)
describes the standard correlation model.

## Correlation boundaries

Chained replay requires fixed `as_of_unix_micros`, stable event IDs (1–1024 bytes),
signed microsecond timestamps (including dates before 1970), at most 4096 occurrences per intermediate
group, ten correlation levels including the root and 64 intermediate nodes.
Two detections may match one event, but their observations of its time and value
must agree. Child emissions are deduplicated per emitted group, physical event and propagation
wave; merging groups preserves their distinct occurrences. Detector declaration
order and child dispatch order are retained within each event. Invalid numeric strings do not enter numeric state. Parsed nonfinite inputs
remain in sum/average state and establish session anchors; median/percentile
calculations use only finite inputs. Infinite results retain their comparison
meaning; NaN results satisfy no threshold. Empty median/percentile state has no
aggregate and emits nothing.

Chains support numeric and distinct parents of correlation children, including
child metrics and original-event fields. With `correlation_evidence_limit`, they
retain complete canonical original contributions through nested children and
shared branches. Qualified frozen scans can execute these chains over retained
hot sources and Iceberg snapshots under the same history and resource bounds.

`correlation_events` emits every transient root alert, with distinct dispatch
identities and optional original evidence. It supports independent full/reference
display, suppression/reset, per-rule computational retention and
consistent window overrides across nodes. Retention preserves session anchors,
applies separately to each temporal reference, and keeps matching original
contributions. It does not increase the independent replay admission budget. Default/view SQL returns checkpoint
aggregates. `rsigma.timestamp_field` also applies across the collection, including
chains and qualified frozen scans: extraction precedes correlation time filtering,
with explicit skip, captured evaluation time or recorded processing time fallback.
A separate [scheduled replay profile](execution-contract.md#scheduled-event-time-replay)
qualifies count/ordered rules over frozen out-of-order inventories for sliding,
tumbling and session windows, with restored retries and explicit late-snapshot
corrections. This does not imply arrival-order daemon parity.
Logical clocks use evaluator-compatible whole seconds; physical clocks retain
microseconds. `rsigma.include_event` is accepted as evaluator detection-result
metadata: it does not change SQL row projection (`fields`) or enable correlation
evidence. Use `rsigma.correlation_event_mode` and an original-event carrier for
that output. Unknown runtime attributes remain rejected during replay. See the [backend chain contract](clickhouse.md)
for identity, source-history and evidence requirements.

Exact ordinary sessions allow at most 4096 distinct timestamps per group and
16384 original hits per numeric session, including excluded inputs. Only retained
aggregate values advance session anchors. Missing/container distinct keys and
invalid numeric inputs remain evidence and state-reset triggers; empty
count/sum/average epochs have zero value (negative zero for sum) and NULL anchors, and empty
median/percentile epochs emit nothing. Numeric parsing preserves signed underflow
and overflow. Parsed nonfinite values anchor sessions; median/percentile calculations
exclude them, while sum/average retain them. NaN results satisfy no threshold,
and infinite results retain their comparison meaning. The runner encodes nonfinite
aggregate values explicitly as strings. These parsing and arithmetic guarantees
also apply to sliding/tumbling numeric windows and numeric chain intermediates.
Sum/average preserve signed zero and replay timestamp/textual-ID order. Without
an unambiguous order, ordinary windows accept equal tied values or a sufficient
proof that all reductions are exact and finite (also any at-most-two-value input);
other conflicting ties are refused. Sliding/tumbling retain all occurrences under
host memory/time budgets, without imposing the numeric session hit cap.
Scheduled publication excludes unanchored epochs; anchored
sessions close at `min(last + gap, first + timespan) + 1 microsecond`. A scan whose
first matching event could connect to an unseen predecessor is refused. Events
arriving beyond the allowed-lateness policy need explicit host reconciliation.
Each scheduled scan rereads history from its retained origin; there is no persisted
incremental session state. Read cost grows with retained history, and the bounds
above still apply. Changing the origin requires a new checked history boundary.

The runner also bounds SQL bytes, rule counts, settings, rows, memory and execution
time. A large valid rule can exceed those operational limits. See the detailed
[backend](clickhouse.md), [data contract](../rsigma-data/README.md), and
[runner](../rsigma-antalya-runner/README.md) references.

## Evidence and performance

The [supplied SQL corpus](../scripts/clickhouse-corpus/README.md) is already a
checked-in fixture derived from `sql_and_sql_mv`. Its 300 predicates and regression
cases exercise SQL execution and data semantics with generated control events.

The executable matrix uses `distinct_mode=exact` and compares independent expected
results with the pinned Rust evaluator and actual Antalya SQL. Engine guard tests check explicit refusals;
runner fixtures separately test transport, authorization and retained sources.
Passing these tests does not establish production throughput or arbitrary
late-arrival semantics. The [pinned pySigma/Elasticsearch comparison](performance.md)
measures conversion separately from actual query execution on admitted synthetic
workloads; unsupported and mismatching routes are excluded from timing comparisons.

## What SQL cannot recover

The implementation limits above are not proofs that the rules are inexpressible
in SQL. Antalya queries remain the execution target; the Rust evaluator is a
differential test oracle, not an automatic execution fallback.

A query cannot reconstruct information its inputs no longer contain. For example,
if both `{}` and `{"x": null}` were stored as the same SQL NULL, no predicate on
that column can distinguish their original presence. Likewise, two distinct
integers rounded to the same Float64, discarded array members/order, or events
removed by retention cannot be recovered from that storage. Preserve the original
data or ingest it again using a faithful contract. If the original order of
simultaneous events is lost, SQL cannot reproduce an order-sensitive streaming
reduction: `(1e16 + 1) - 1e16` yields zero, while `(1e16 - 1e16) + 1` yields one.
Retain a stable ordering key or establish that the particular reduction is
independent of order; a fabricated order cannot recover the original result.

A missing referenced rule has no defined detection predicate; a corrupt state
code has no defined event meaning. Both are input errors, not SQL limitations.
A finite snapshot also cannot determine whether a future or late event will
arrive. Final session results therefore require an explicit completeness policy
(or subsequent reconciliation). Cross-block windows require retained history or
state; a materialized view evaluating only the current insert block lacks those
inputs. These boundaries concern available information and execution lifecycle,
not an assertion that valid Sigma correlations inherently require Rust execution.
