# Data contracts and rule qualification

`rsigma-data` preserves the state and type of selected event fields, maps Sigma
names to physical columns, and checks a rule collection against a declared source
and host-supplied column metadata. It is our integration code, outside the upstream
patch. It does not migrate storage or implement an ingestion service.

Prepare upstream with `python3 scripts/upstream.py prepare`, then try:

```sh
cargo run --locked --manifest-path rsigma-data/Cargo.toml -- qualify \
  rsigma-data/examples/contract.json rsigma-data/examples/rule.yml \
  rsigma-data/examples/columns.json
cargo run --locked --manifest-path rsigma-data/Cargo.toml -- project \
  rsigma-data/examples/contract.json rsigma-data/examples/events.jsonl
```

`qualify` writes a JSON report: exit 0 means compatible with the checked schema
and backend conversion profile; exit 2 means incompatible; exit 1 means invalid
input or a processing failure. `project` writes canonical JSON lines, preserving
missing, null and typed values. It validates the complete bounded input before
writing output, so a bad later event does not leave a partial successful result.
The commands perform no network queries and do not execute the rules.

`native CONTRACT.json EVENTS.jsonl` emits physical ingestion rows using the same
bounded, all-or-nothing batch validation. `native-schema CONTRACT.json` exports
the decoder descriptor for a version 3 contract.

## Contract

The [example](examples/contract.json) is the complete version 1 format. Each field
has a Sigma name, a source `path` expressed as literal JSON object-key components,
a physical flat `column`, and a scalar `type`: `string`, `bool`, `int64`, `uint64`
or `float64`. Dotted keys in a path component are literal keys, not separators.

`optional` permits an absent path; `nullable` permits an explicit null at that
path. Both default to false. `array` selects a scalar array; `element_nullable`
permits null elements inside it. Version 1 rejects objects and nested arrays. Implicit scalar conversions are
rejected in every profile. Floating fields require JSON floating numbers; integers are not
silently rounded into Float64. The canonical value retains its declared type.

| Input | Canonical cell |
| --- | --- |
| Missing path | `{"state":"missing"}` |
| Explicit null | `{"state":"null"}` |
| Empty string | `{"state":"value","value":{"type":"string","value":""}}` |
| Empty array | `{"state":"value","value":{"type":"array","value":[]}}` |

A null ancestor makes a child path absent; a scalar/array ancestor where an object
is required is a schema error. Unknown input fields are ignored by the projection.
A SHA-256 contract identity covers the version, dataset, logsource, path mappings,
types and defaults. Input JSON key order does not change that identity. Every
canonical event carries it; duplicate logical field names or physical columns
are rejected.

Contracts are limited to 1 MiB and 64 fields; names/components to 128 bytes and
paths to 16 components. Projection bounds both the input and selected values to a
4 MiB structural budget, with nesting at most 32. CLI rule/event inputs are at
most 4 MiB. Qualification also caps a conservative estimate of expanded SQL work
at 64 MiB; repeated selections and correlation branches count toward this budget.
Projection batches allow at most 1024 events, and output is limited to 8 MiB.

## Flat storage and fidelity

`Contract::project_json` parses original JSON bytes without coercing integer tokens
into floating numbers, and rounds floating tokens to binary64 using Rust's float
parser. Integer tokens outside Int64/UInt64 and nonfinite floats are rejected.
Use it at ingestion boundaries. `Contract::project` accepts already parsed values;
it cannot recover precision or original numeric types lost by the caller's parser.
Both produce canonical cells. `CanonicalEvent::to_sigma_json`
provides logical fields to the Rust evaluator. `Contract::native_row` produces the
mapped storage values. In legacy version 1, optional/nullable scalars use Nullable
columns and **collapse missing and null into SQL NULL**. The version 2 profiles
below preserve the distinction explicitly.

Without explicit state metadata, qualification refuses presence-sensitive
`value_count` and `exists` only when a field is both optional and nullable.
Required nullable fields are always present; optional nonnullable fields use SQL
NULL exclusively for missing values. Exact scalar field references support nullable, Float64 and
mixed-type operands. Fields that are both optional and nullable require explicit
state metadata, because SQL NULL alone cannot distinguish missing from null. A present,
nullable field can be counted using the pinned evaluator/backend semantics.
Optional or nullable whole arrays are also refused without state metadata;
they are never substituted with empty arrays. Numeric types must match the
physical schema exactly; this profile does not infer safe ingestion casts.

`project` validates the rows passed to it. Schema metadata alone cannot establish
that historical rows obeyed the contract, or repair information already lost.
The caller must use authoritative metadata, validate ingestion and reject drift.
ECSpect sources use the [runner’s contract-aware adapters](../rsigma-antalya-runner/README.md#optional-data-contract-gate); support depends on the retained physical descriptor.

## Version 2 storage profiles

A version 2 contract selects exactly one of these profiles:

- `json_string_column`: a required physical `String` column holding canonical
  JSON with logical Sigma keys. Root `column` names must equal logical names
  (omitting them uses the logical name); `path` maps raw input. Fields may declare
  `type: object`, recursive `properties`, and recursive arrays with `items`. Missing/null/
  empty values, nullable members and integer precision survive projection.
  Shapes are limited to depth 10, 1024 nodes and 64 properties per object; arrays
  to 4096 members. The encoded payload is limited to 1 MiB. Scoped and positional
  predicates are qualified against member shapes. Exact field references support scalar and structured values, including scoped
  left operands. They resolve their right side at the event root; nested values
  retain types, array order and string case, independently of `cased`;
  implicit paths collect terminal values in encounter order; scoped paths retain
  the evaluator’s first-hit lookup. Distinct counts exclude missing and
  structured fields and include explicit null as the string key `null`; the literal string
  `"null"` has the same key, following evaluator semantics. Composite counts
  exclude rows with any missing/structured component and preserve component boundaries.
  Exact sessions preserve these exclusions without advancing accumulator anchors.
- `state_column` on one or more flat fields: each named physical column must be
  `UInt8`, distinct from every value/state column. `native_row` emits 0 for absent,
  1 for explicit null and 2 for a value. Absent/null arrays use an empty physical
  array plus their state, so a real empty array remains state 2. Exists/null
  predicates and distinct counts use the state; runtime guards reject invalid
  states and inconsistent state/value pairs. Fields without metadata retain the
  legacy limitations. Existing rows must be re-ingested from a source that still
  knows their state; SQL NULL cannot reconstruct it.

See [nested JSON](examples/nested-contract.json) and
[flat state](examples/state-contract.json) examples. Duplicate JSON keys are
rejected during byte ingestion. `-0` is retained as floating negative zero and
encoded as `-0.0`. Both guarded profiles require
`short_circuit_function_evaluation=disable`; conflicting host settings fail.

JSON text and tagged JSON also accept `type: number`, preserving each value as
Int64, UInt64 or Float64. Integer tokens use Int64 when representable, then
UInt64; floating tokens keep their binary64 value, including negative zero.
`scalar_or_array: true` permits either a scalar/object or an array of that
declared type, without wrapping scalars or flattening arrays. It is mutually
exclusive with `array: true`. `nullable` still controls the whole field;
`element_nullable` controls array members independently. These options work in
nested properties too. Flat column profiles reject them. Existing contracts
retain their identities and strict fixed-type/fixed-cardinality behavior.

Use `type: array` with an `items` shape for nested arrays, for example:

```json
{"type":"array","items":{"type":"array","nullable":true,"items":{"type":"int64","nullable":true}}}
```

This accepts `[[], null, [1, null]]`. Each `items.nullable` controls that level's
null elements. Explicit arrays cannot combine `items` with `array`,
`scalar_or_array` or `element_nullable`; array items cannot be optional.
The same depth, node, member and payload budgets apply at every level. Sigma 3
paths accept successive signed indices (`Matrix[0][-1]`) and an indexed prefix
before a quantifier (`Records[0][any].x`). A quantifier must end its path
segment: forms such as `Records[any][0]` remain parser errors. SQL ingestion
projection supports these shapes too. Flat storage rejects recursive arrays.
The retained `ecspect.parquet.v1` sidecar adapter reconstructs them; native SDK
fixtures also roundtrip them through opaque JSON and qualify two Iceberg snapshots
with hot/cold overlap.

Use `type: tuple` with positional `elements` for a fixed-length heterogeneous
array, for example `{"type":"tuple","elements":[{"type":"string"},{"type":"int64","nullable":true}]}`.
This accepts `["alpha", null]`; each position is required and has its own type.
Empty tuples are valid, with at most 64 positions and the same recursive budgets.
Tuples support signed indices, implicit member paths, quantified scopes and SQL
ingestion in JSON-text/tagged profiles. They cannot combine `elements` with
`items`, legacy array flags or optional positions. Flat storage and retained
sidecar tuple descriptors remain unsupported.

Use `type: union` with 2–16 `alternatives` for declared heterogeneous values:

```json
{"type":"union","nullable":true,"alternatives":[{"type":"string"},{"type":"object","properties":{"id":{"type":"uint64"}}}]}
```

The original value must match exactly one alternative, including its nested
properties and members. No match or several matches returns a typed union error;
declaration order never resolves ambiguity. For example, positive integers match
both `int64` and `uint64`, and an empty array matches multiple array alternatives.
The enclosing union controls absence/null; alternative roots cannot be optional
or nullable. Nested unions, arrays and tuples share the existing shape limits.
Each visited alternative node adds 16 bytes to the cumulative projection work
budget, including unsuccessful probes; only the selected value is projected.
Flat storage and retained sidecar variant descriptors remain unsupported.

## Version 3 tagged native JSON

`tagged_json_column` selects a required physical `JSON` or `String` column. The
[native contract](examples/native-contract.json) supports the same declared
shapes as version 2 JSON text. Ingest through `native_row` or the CLI:

```sh
cargo run --locked --manifest-path rsigma-data/Cargo.toml -- native \
  rsigma-data/examples/native-contract.json rsigma-data/examples/native-events.jsonl
cargo run --locked --manifest-path rsigma-data/Cargo.toml -- native-schema \
  rsigma-data/examples/native-contract.json
```

The envelope encodes field states, scalar types and literal keys. Float64 values
use unsigned IEEE bit patterns; strings carry a prefix that prevents date
inference. Union nodes retain the declared alternative as
`{"t":9,"i":"u:0","v":...}` (zero-based index). SQL validates that selected
branch; it does not infer the alternative again after projection has discarded
unknown properties. Logical Sigma values omit the union wrapper.
SQL validates the contract identity and encoded values, then restores
the logical event before evaluating predicates and correlations. No Rust fallback
executes rules. Existing natural JSON requires re-ingestion from original events
to recover distinctions already lost in storage.

`Contract::sql_projection(column)` projects original JSON from a required String
column entirely in SQL. It returns one tuple expression and its ordered physical
columns for tagged, JSON-text and flat/state contracts. It validates unselected
input too, preserves numeric categories and applies each carrier's own budgets.
Use `short_circuit_function_evaluation=disable` and
`output_format_json_quote_64bit_integers=0`. Source admission and publication
metadata remain separate responsibilities.

Pass the exported descriptor as the `tagged_json_schema` backend option and the
physical column name as `json_string_field` when using standalone CLI/MCP
conversion. Set `tagged_json_storage=text` for a `String` carrier; the default
`json` requires `JSON`. The runner infers the carrier from verified source
metadata. The descriptor is data,
not a SQL expression; unknown/duplicate fields and invalid shapes are rejected.
Keep event identity, tenant and timestamps as separate physical scan columns.
`rsigma.timestamp_field` can select an effective correlation clock from logical
fields. Qualification maps flat candidates through the contract; absent defaults
cannot address unrelated physical columns. JSON candidates read canonical logical
paths. A preconfigured policy conflicting with the collection is refused. Flat
clock paths support signed indices and escaped brackets while retaining
exact-key priority through column mappings. If an optional nullable/array literal
key can mask an indexed path, a state column must distinguish absence from null;
otherwise qualification reports `timestamp_path_state_lost`. Required literal
keys do not require their shadowed array roots. Malformed escaped paths retain
the evaluator's extra root-presence dependency, with the same state requirement.
Frozen scans extract the clock
before time filtering and retain the physical columns.

For Iceberg, export the encoded payload as a Parquet UTF8 string with
`toJSONString(payload) AS payload` and
`SETTINGS output_format_json_quote_64bit_integers=0`. This preserves the envelope's integer bit
patterns and prefixed strings and avoids the pinned Iceberg importer's unsupported
JSON-annotated Parquet statistics. Do not export the original natural JSON in its
place. Hot `JSON` and cold `String` payloads use the same contract identity; the
runner decodes each source before merging and checking duplicate event IDs.
Whitespace and key order do not create conflicts, but different logical values do.
Malformed envelopes, duplicate keys and contract mismatches fail execution.
Generated queries also require this integer-serialization setting and reject
conflicting overrides; the runner forwards it with the other query settings.

## Sigma Filters

`expand_filters` validates stable ID/name targets and logsource containment, then
uses upstream filter application exactly once before field mapping. Filter-only
fields therefore participate in qualification and correlated dependencies.
Unresolved/ambiguous targets, title-only references, incompatible Sigma majors or
taxonomies, malformed conditions, custom runtime behavior and collisions with
`__filter_` selection names produce typed `FilterError`s. Expansion is bounded
before cloning. Invalid filter input is an error, not an ignored exclusion.

## Qualification

`qualify(contract, collection, columns, backend)` returns a report and keeps the
mapped collection/backend together. `into_executable()` returns them only when
the report is compatible. The same upstream field-mapping transformation handles
detection and displayed fields, field references, correlation keys, value fields and aliases.

Checks include reachable selections (unused detections do not require fields),
logsource compatibility, physical column names/types, correlation input shapes,
presence-sensitive counting, timestamp metadata, unsupported conversion and
failed dependencies. Reports contain identifiers, field mappings and stable issue
codes, not rule match literals. No query, event data or converter error text is
included in the report. Existing collections with parser diagnostics are refused.

| Code | Meaning |
| --- | --- |
| `field_unmapped` | A required Sigma field has no contract mapping |
| `column_missing` / `column_type_mismatch` | Physical metadata differs from the field contract |
| `logsource_mismatch` | The declared source does not satisfy the rule logsource |
| `presence_lost` / `array_presence_lost` | Flat encoding cannot preserve semantics required here |
| `fieldref_semantics_unsupported` | Field comparison lacks presence metadata or uses a non-string field name |
| `backend_error_title_ambiguous` | A converter failure cannot be attributed uniquely among duplicate titles |
| `scalar_required` | An object is used in a predicate that requires a scalar |
| `dependency_unresolved` / `dependency_incompatible` | A referenced rule cannot be used |
| `timestamp_schema` / `timestamp_fallback_schema` / `event_identity_schema` | Required physical metadata is absent or incompatible |
| `backend_*_unsupported` / `backend_unsupported` / `backend_approximation` | Conversion refused the rule or requires approximation |

Untagged native JSON, `clickhouse.*` overrides and approximate sessions are not
qualified. Supported `rsigma.*` attributes are `timestamp_field`,
`max_group_entries`, `correlation_event_mode` and `max_correlation_events`, plus
`suppress` and `action` for per-trigger correlation output; other runtime
overrides are refused. Whole-event keywords support JSON-text storage and
declared native scalar/array columns, including decoded version 3 events;
undeclared physical metadata is excluded. Object scopes require version 2
JSON-text storage or version 3 tagged JSON. Cased scalar field references preserve value types; default
scalar comparisons use evaluator scalar text. Exact JSON-text array/object comparisons
preserve nested types and case; object key order is irrelevant. Explicit null equals explicit null; missing
never matches. Field references follow the evaluator's promotion of UInt64 values
above Int64::MAX to Float64; canonical storage still preserves their UInt64 bits.
Correlation references use IDs/names; title-keyed field aliases are checked against
the actual source field. Displayed names are always literal in qualified queries, including names such as
`length(x)`, `x as y` or `*`; they must resolve to declared fields.
The ordinary converter/evaluator APIs retain their existing capabilities.
Exact sessions are qualified, subject to the backend's runtime limit of 4096 distinct
timestamps per group, 16,384 original hits per numeric session and event-order
guards. Numeric strings support signed underflow/overflow and nonfinite spellings
in exact sessions; raw JSON numeric tokens must still satisfy the data contract. Numeric containers are qualified and excluded from the accumulator, while
their detections remain evidence and state-reset triggers; see the
[session contract](../docs/clickhouse.md#correlations).
Compatibility is not a guarantee of matches, performance, complete Sigma
conformance, row quality, source authorization or runner preparation limits.

`qualify_events` checks the per-trigger correlation profile, including supported
`rsigma.suppress`, `rsigma.action` and `rsigma.max_group_entries` attributes.
A retained child may also feed a checkpoint root under `qualify`; an active
retention policy on the root itself requires the event output profile. Unsupported attributes still
produce an incompatible report. Use the corresponding runner
`data::prepare_qualified_scan_events` API with a complete retained history origin
and immutable sources; qualification alone does not establish history completeness.

## Runner and tests

`rsigma_antalya_runner::data::prepare_qualified` checks the contract before calling
the existing bounded `prepare` API. An incompatible report returns no prepared
queries. The result keeps the report alongside the prepared queries; callers
should retain it with execution evidence. Existing `prepare` APIs are unchanged.
The host still owns snapshot binding, authorization, retention and execution.
`data::prepare_qualified_scan` carries the checked backend into immutable hot or
Iceberg scans. JSON payloads must be required String in every source; flat inputs
must have identical physical schemas. ECSpect-projected sources require a separate
adapter for this gate. Retain the report and contract alongside source evidence.

```sh
cargo test --locked --manifest-path rsigma-data/Cargo.toml
cargo run --locked --manifest-path tests/sigma-execution/Cargo.toml -- \
  --engine --filter data_contract --output local/data-contract-engine-run
```

The engine fixtures compare independent expected results with the Rust evaluator
and actual Antalya after raw-event projection, field mapping, flat-state storage
and nested JSON-text storage.
They cover missing/null/empty detection and grouped distinct counting across
adjacent integers above 2^53. Broader rule cases remain in the execution matrix.

Count chains are qualified when every dependency is compatible and the backend
accepts their shape. Their replay identity, time and capacity checks remain runtime
requirements; see [chained correlations](../docs/clickhouse.md#chained-correlations).

Qualification binds observed numeric and non-floating scalar metadata into the
backend. This shortens SQL for typed predicates and correlation keys and preserves
index-visible String expressions. Prebound metadata must match the observed
schema exactly; typed errors retain the schema mismatch cause. Missing or changed
columns require requalification. JSON, arrays and explicit field-state profiles
keep their respective conversion paths. See the [backend reference](../docs/clickhouse.md).

Qualification accepts the backend's explicit hybrid-HLL distinct policy while
retaining per-rule `distinct_mode: "hll"` provenance, including estimated
dependencies. These reports use version 2; exact-only reports keep version 1 and
omit that field. Compatibility means the declared schema and selected policy can
execute, not that estimated thresholds equal the exact evaluator. All other
conversion warnings still block qualification. Set the backend's `distinct_mode`
to `exact` for strict cardinality comparisons; see the
[cardinality policy](../docs/optimizations.md#distinct-cardinality-policy).

## Governed site packages

`registry::PreparedPackage::decode` dispatches strict v1 and v2 wire formats.
V1 history retains its original deployment selectors and enforcement semantics.
V2 bodies require `owner`, `ticket`, `reason`, explicit `observe` or `enforce`,
finite `valid_from`/`valid_until`, the pinned Git commit and exact detection IDs.
They have no exception-level environment or pipeline. Deployment `Scope` and
expected compiler/processing/catalogue digests remain mandatory.

The v2 Sigma Filter uses an outer `not` around the approved candidate. A positive
exact `site.id|cased` selection must structurally guard every OR branch. Site IDs
follow `[a-z0-9][a-z0-9_-]{0,63}`. Wildcards, null, empty, case-insensitive or
negative-only site constraints cannot establish a guard. A conjunction needs a
guarded term; every disjunction needs guarded branches. Selector expressions and
nested array scopes may express behavior beneath an explicit site conjunct but
cannot independently prove site applicability. This is a bounded authoring policy,
not a replacement Sigma event evaluator.

`collection()` returns effective rules after shared Git filters and enforced
operational filters have been expanded together once. `original_collection()`
contains shared Git filters only. Each `observations()` entry retains the exception
ID, revision and target IDs with a detection-only collection intersecting that
same positive candidate. Observation is measured **before all operational enforced
exceptions**; overlapping observation revisions each count their own matching
inputs. These collections do not change correlation grouping or simulate final
correlation alerts.

The host maps logical `site.id` to Normalizr's trusted
`ecspect.target.ingestion_site.id`, includes that mapping in its expected processing
identity, and preserves it through projection/replay. Missing, null, empty,
unknown and differently cased site values never grant a candidate match.
`bytes()`, `package_id()`, `scope()`, `context()` and `generation()` retain audit
identity. `check_valid_at(now)` checks the inclusive issue time and exclusive first
lease/start/end boundary; reusing a prepared collection never renews the lease.
