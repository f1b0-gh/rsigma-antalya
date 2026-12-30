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

For correlation qualification, a physical `timestamp` column of type
`DateTime64(9)` selects the nanosecond clock. Lower supported precisions use
the microsecond clock.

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

The [example](../rsigma-data/examples/contract.json) is the complete version 1 format. Each field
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
mapped storage values. In the version 1 flat profile, optional/nullable scalars use Nullable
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
ECSpect sources use the [runner’s contract-aware adapters](runner.md#optional-data-contract-gate); support depends on the retained physical descriptor.

### Original-stream field observations

Enable `original-stream` to call `Contract::observe_json` on an original object.
The result distinguishes missing, explicit null, incompatible shape and present
value for every mapped field. A scalar/array ancestor is incompatible. A null
ancestor makes the descendant missing. Apply the field’s `optional` and
`nullable` settings when deciding whether evaluation can proceed. Malformed
documents and exhausted budgets produce the same errors as strict projection.

`validate_original_json` requires an object of at most 1 MiB and checks parsing,
numeric values and depth. `qualify_original_stream` checks mapped fields and
logsource on an admitted native-stream collection using a version 2 JSON-text
contract. Filters, parser diagnostics, whole-document keyword searches and
correlation aliases make the report incompatible. Detectr owns execution.

## Version 2 storage profiles

A version 2 contract selects exactly one profile.

| Profile | Physical representation | Qualification |
|---|---|---|
| [JSON text](../rsigma-data/examples/nested-contract.json) | A required `String` in `json_string_column`. Root column names equal the logical Sigma names. Raw paths map to those names. | Preserves missing, null, empty values, nullable members and numeric types. Validates scopes and positional reads against the declared object/array shapes. |
| [Flat state](../rsigma-data/examples/state-contract.json) | A distinct `UInt8` `state_column` on one or more fields. Values are 0 for absent, 1 for explicit null, 2 for present. A missing or null array uses a physical empty array with the corresponding state. | Presence tests and distinct counts inspect the state. Invalid states or inconsistent state/value pairs fail execution. Fields without state columns use flat semantics. |

Both profiles require `short_circuit_function_evaluation=disable`. Byte
ingestion refuses duplicate JSON keys and encodes integer token `-0` as
floating `-0.0`. Reconstructing a lost field state requires the original input.

**Nested shapes.** JSON-text and tagged contracts allow depth 10, 1024 shape
nodes, 64 properties per object and 4096 members per array. The JSON-text
payload limit is 1 MiB. `type: object` declares recursive `properties`.
`type: number` retains Int64, UInt64 or Float64, choosing Int64 for
representable integer tokens. `scalar_or_array: true` preserves either a
single declared value or an array of that shape. This option excludes
`array: true`. Whole-field nullability and `element_nullable` are independent.
Flat storage refuses these shape extensions.

Use `type: array` with an `items` shape for nested arrays, for example:

```json
{"type":"array","items":{"type":"array","nullable":true,"items":{"type":"int64","nullable":true}}}
```

This shape accepts `[[], null, [1, null]]`. Each `items.nullable` controls that level's
null elements. Explicit arrays cannot combine `items` with `array`,
`scalar_or_array` or `element_nullable`; array items cannot be optional.
The same depth, node, member and payload budgets apply at every level. Sigma 3
paths accept successive signed indices (`Matrix[0][-1]`) and an indexed prefix
before a quantifier (`Records[0][any].x`). A quantifier must end its path
segment: forms such as `Records[any][0]` remain parser errors. SQL ingestion
projection supports these shapes too. Flat storage rejects recursive arrays. The
`ecspect.parquet.v1` sidecar adapter reconstructs them from its retained descriptor.

Use `type: tuple` with positional `elements` for a fixed-length heterogeneous
array, for example `{"type":"tuple","elements":[{"type":"string"},{"type":"int64","nullable":true}]}`.
This accepts `["alpha", null]`; each position is required and has its own type.
Empty tuples are valid, with at most 64 positions and the same recursive budgets.
Tuples support signed indices, implicit member paths, quantified scopes and SQL
ingestion in JSON-text/tagged profiles. They cannot combine `elements` with
`items`, array flags or optional positions. Flat storage does not support tuples.
The runner reconstructs retained positional
ECSpect tuples; see its [fixture contract](fixtures.md#ecspect-tuples).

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
Flat storage does not support unions. Retained ECSpect variants require the
runner’s [descriptor checks](fixtures.md#ecspect-variants).

## Version 3 tagged native JSON

`tagged_json_column` selects a required physical `JSON` or `String` column. The
[native contract](../rsigma-data/examples/native-contract.json) supports the same declared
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

For standalone conversion set `tagged_json_schema` to the exported decoder
descriptor and `json_string_field` to the physical column name.
`tagged_json_storage=json` (default) requires `JSON`, and `text` requires
`String`. The runner infers the carrier from admitted metadata. Unknown or
duplicate descriptor fields, invalid shapes and contract mismatches fail.

Keep physical event ID, tenant and clock columns separate. A collection with
`rsigma.timestamp_field` can select a logical correlation clock. Qualification
binds candidates to logical fields and refuses conflicting preconfigured
policies. In a flat mapping a literal key masks its indexed path whenever
present, including null. An optional nullable/array literal key that could
mask a path requires state metadata (`timestamp_path_state_lost`). Required
literal keys do not require their shadowed array roots. Malformed escaped
paths retain the evaluator's root-presence dependency. The source scan
extracts the effective clock before filtering. [Clock semantics](clickhouse.md#correlations)

For Iceberg export the envelope as Parquet UTF8 with `toJSONString(payload) AS
payload` and `SETTINGS output_format_json_quote_64bit_integers=0`. This
preserves integer bit patterns and prefixed strings, and avoids JSON-annotated
Parquet statistics unsupported by the pinned importer. Use the same contract
identity for hot `JSON` and cold `String` sources. The runner decodes them
before checking duplicate IDs. Whitespace and key order are immaterial.
Changes to logical values, malformed envelopes and conflicting settings fail.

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
the report is compatible. Field mapping covers detections, displayed fields,
field references, correlation keys, value fields and aliases.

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

Qualification refuses untagged native JSON, `clickhouse.*` rule overrides,
approximate sessions and unknown runtime attributes. It supports
`rsigma.timestamp_field`, `rsigma.max_group_entries`,
`rsigma.correlation_event_mode` and `rsigma.max_correlation_events`. For
per-trigger output, `qualify_events` also admits `rsigma.suppress` and
`rsigma.action`. Active root retention needs event output. A retained child
can feed a checkpoint root. Event replay requires complete retained history
and immutable sources.

Whole-event keywords search declared logical values. Object scopes require
JSON text or tagged storage. Cased references preserve scalar types. Structured
equality preserves nested types, string case and array order. Explicit null
equals explicit null. Missing operands never match. Correlation references
resolve by ID/name. Displayed names such as `length(x)`, `x as y` and `*` are
literal and must resolve to declared fields. [Predicate and session semantics](clickhouse.md)

Qualification binds observed numeric and non-floating scalar metadata to the
backend. Prebound metadata must match exactly, and changed columns require
requalification. Every dependency in a chain must qualify. Runtime limits
still apply to history, identity and group size. [Chain limits](clickhouse.md#chained-correlations)

The backend defaults to exact `value_count`. With hybrid HLL enabled, affected rules and
dependent correlations carry `distinct_mode: "hll"` in a version 2 report.
Exact-only reports use version 1 and omit the field. Other converter warnings
block qualification. For strict comparisons set `distinct_mode=exact`.
[Cardinality policy](optimizations.md#distinct-cardinality-policy)

## Runner and tests

`rsigma_antalya_runner::data::prepare_qualified` checks the contract before calling
the existing bounded `prepare` API. An incompatible report returns no prepared
queries. The result keeps the report alongside the prepared queries; callers
should retain it with execution evidence. The host owns
snapshot binding, authorization, retention and execution.
`data::prepare_qualified_scan` carries the checked backend into immutable hot or
Iceberg scans. JSON-text payloads require a String column; tagged payloads accept
the contract’s JSON or String carrier. Flat inputs must have identical physical
schemas. ECSpect sources pass through their [contract-aware adapters](runner.md#optional-data-contract-gate).

```sh
cargo test --locked --manifest-path rsigma-data/Cargo.toml --features original-stream
cargo run --locked --manifest-path tests/sigma-execution/Cargo.toml -- \
  --engine --filter data_contract --output local/data-contract-engine-run
```

The engine fixtures check independent expected results in Rust and SQL after
raw-event projection, field mapping, flat-state or JSON-text storage. Cases
include missing/null/empty detection and grouped distinct counting across
adjacent integers above 2^53. [Execution matrix](qualification/sigma-execution.md)

## Governed site packages

`registry::PreparedPackage::decode` validates the V1 package, expected scope,
compiler/processing/catalogue identities, lease and Sigma content before preparing
its effective and observation collections. An exception requires exact detection
IDs, a positive site guard, owner, ticket, reason, finite validity and an explicit
`observe` or `enforce` mode.

The host maps logical `site.id` to Normalizr's trusted
`ecspect.target.ingestion_site.id` and binds that mapping into its processing
identity. Reusing a prepared collection does not renew its lease.

See the [registry responsibilities](sigma-registry.md) and the
[package reference](registry-package.md) for the wire schema, predicate
semantics, preparation APIs and admission limits.
