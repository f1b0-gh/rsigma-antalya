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

## Contract

The [example](examples/contract.json) is the complete version 1 format. Each field
has a Sigma name, a source `path` expressed as literal JSON object-key components,
a physical flat `column`, and a scalar `type`: `string`, `bool`, `int64`, `uint64`
or `float64`. Dotted keys in a path component are literal keys, not separators.

`optional` permits an absent path; `nullable` permits an explicit null at that
path. Both default to false. `array` selects a scalar array; `element_nullable`
permits null elements inside it. Objects, nested arrays and implicit conversions
are rejected. Floating fields require JSON floating numbers; integers are not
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
mapped flat values for storage: optional/nullable scalars use Nullable columns.
This last encoding **collapses missing and null into SQL NULL**. The canonical
cells retain the distinction; the existing SQL profile cannot recover it.

Qualification therefore refuses `value_count` over optional fields and `exists`
on nullable fields. Exact field references require nonnullable operands with the
same type; Float64 exact field references are refused because text conversion
cannot preserve every numeric equality. A present,
nullable field can be counted using the pinned evaluator/backend semantics.
Optional or nullable whole arrays are also refused in this storage profile;
they are never substituted with empty arrays. Numeric types must match the
physical schema exactly; this profile does not infer safe ingestion casts.

`project` validates the rows passed to it. Schema metadata alone cannot establish
that historical rows obeyed the contract, or repair information already lost.
The caller must use authoritative metadata, validate ingestion and reject drift.
This increment does not change the ECSpect storage recipe: its existing scalar
projection remains available, with its current null/presence limitations.

## Qualification

`qualify(contract, collection, columns, backend)` returns a report and keeps the
mapped collection/backend together. `into_executable()` returns them only when
the report is compatible. The same upstream field-mapping transformation handles
detection and displayed fields, field references, correlation keys, value fields and aliases.

Checks include reachable selections (unused detections do not require fields),
logsource compatibility, physical column names/types, scalar correlation inputs,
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
| `fieldref_semantics_unsupported` | Exact field comparison cannot preserve typed/null equality |
| `output_expression_unsupported` | A displayed column would be interpreted as SQL syntax |
| `backend_error_title_ambiguous` | A converter failure cannot be attributed uniquely among duplicate titles |
| `scalar_required` | A grouping/value input is an array |
| `dependency_unresolved` / `dependency_incompatible` | A referenced rule cannot be used |
| `timestamp_schema` / `event_identity_schema` | Required physical metadata is absent or incompatible |
| `backend_*_unsupported` / `backend_unsupported` / `backend_approximation` | Conversion refused the rule or requires approximation |

This is a conservative flat-column profile. Native JSON and JSON-text execution, keyword and
object-scope detections, Sigma filter documents, `clickhouse.*`/`rsigma.*` rule
behavior overrides and approximate sessions are not qualified.
Correlation references use IDs/names; title-keyed field aliases are checked against
the actual source field. Displayed column names interpreted by the backend as
expressions, aliases or `*` are refused.
The ordinary converter/evaluator APIs retain their existing capabilities.
Exact sessions are qualified, subject to the backend's runtime limit of 4096 distinct
timestamps per group, 16,384 numeric hits per session, and its numeric/value input guards; see the
[session contract](../docs/clickhouse.md#correlations).
Compatibility is not a guarantee of matches, performance, complete Sigma
conformance, row quality, source authorization or runner preparation limits.

## Runner and tests

`rsigma_antalya_runner::data::prepare_qualified` checks the contract before calling
the existing bounded `prepare` API. An incompatible report returns no prepared
queries. The result keeps the report alongside the prepared queries; callers
should retain it with execution evidence. Existing `prepare` APIs are unchanged.
The host still owns snapshot binding, authorization, retention and execution.
For the immutable scan APIs, qualify first and pass the returned mapped collection
through the existing source preparation path using the same checked source schema.

```sh
cargo test --locked --manifest-path rsigma-data/Cargo.toml
cargo run --locked --manifest-path tests/sigma-execution/Cargo.toml -- \
  --engine --filter data_contract --output local/data-contract-engine-run
```

The engine fixtures compare independent expected results with the Rust evaluator
and actual Antalya after raw-event projection, field mapping and flat storage.
They cover missing/null/empty detection and grouped distinct counting across
adjacent integers above 2^53. Broader rule cases remain in the execution matrix.

Count chains are qualified when every dependency is compatible and the backend
accepts their shape. Their replay identity, time and capacity checks remain runtime
requirements; see [chained correlations](../docs/clickhouse.md#chained-correlations).
