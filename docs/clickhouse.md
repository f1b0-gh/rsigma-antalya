# ClickHouse / Antalya Backend

The `clickhouse` backend (aliases: `ch`, `antalya`) converts Sigma rules into ClickHouse SQL. It targets upstream ClickHouse and Altinity's [Project Antalya](https://docs.altinity.com/altinityantalya/) builds, where security logs live as Iceberg tables in object storage and queries fan out to stateless swarm clusters.

The public backend generates SQL. It does not provide an Antalya execution
adapter, durable orchestration, or alert publication. The engine tests use
Antalya **26.6.8.20004.altinityantalya**; compatibility with other ClickHouse
versions depends on their SQL and JSON support.

The backend rejects unsupported regex semantics, unsupported storage profiles, and
unsupported correlation state. JSON null/missing collapse, ingestion-time
numeric loss, and cross-field keyword matching remain semantic limits.

After preparation, run `cargo run --locked --manifest-path local/upstream/rsigma/Cargo.toml -p rsigma -- backend convert --help` for the CLI options.

```bash
rsigma backend convert rules/ -t clickhouse \
  -O database=ice -O table=security.windows \
  -O object_storage_cluster=swarm
```

This selects from ``ice.`security.windows` `` and appends
`SETTINGS precise_float_parsing = 1, object_storage_cluster = 'swarm'`.
Generated predicates include typed scalar conversion expressions described below.

Detection conditions support `N of` selectors by counting true selection
predicates, including under negation and other boolean expressions. This avoids
expanding every possible combination. The [execution matrix](../tests/sigma-execution/README.md)
checks these cases against explicit expected results.

## Backend options

Pass options via `-O key=value`. Unknown keys are ignored.

| Option | Default | Effect |
|--------|---------|--------|
| `distinct_mode` | `hll` | `value_count` uses hybrid `uniqCombined64(17)`; `exact` uses `uniqExact`. Event and temporal identity counts stay exact. Estimated dependencies propagate provenance; [exact confirmation](optimizations.md#distinct-cardinality-policy) requires full replay. |
| `table` | `security_events` | Events table. Quoted as one identifier, so an Iceberg table name such as `security.windows` stays whole. Overridden by pipeline `set_state` (`table`) and the per-rule `clickhouse.table` custom attribute. |
| `database` | unset | Database qualifying the table (`database.table`), typically a `DataLakeCatalog` database on Antalya. Overridden by pipeline state (`database`, or `schema`) and the `clickhouse.database` custom attribute. |
| `timestamp_field` | `timestamp` | `DateTime`/`DateTime64` column used by correlation windows. |
| `timestamp_fallback` | `evaluation` | With `rsigma.timestamp_field`: `skip`, `evaluation`, or `recorded:<physical column>`. |
| `timestamp_schema` | unset | JSON map of available flat field names to SQL types for logical timestamp extraction. Qualification supplies this metadata. |
| `as_of_unix_micros` | current query time | Signed 64-bit epoch microseconds fixing correlation evaluation time. Every correlation excludes later events. Required for reproducible scheduled or historical queries. |
| `event_id_field` | unset | Physical column holding stable logical event identity, including in JSON mode. Required for deterministic per-row counts when timestamps tie. |
| `correlation_evidence_limit` | unset | Include complete sorted `(detection, event_id, timestamp)` contributions in `__rsigma_contributions`. Requires `event_id_field` and a limit of 1 to 16,384. Missing/empty identities, duplicate detection/event pairs and excess contributions fail the query; they are never truncated. Detection names are limited to 256 bytes and event IDs to 1,024 bytes. Unsupported for per-event `sliding_window` event counts. |
| `json_field` | unset | Events live in this native `JSON` column; see [JSON mode](#json-mode). |
| `json_string_field` | unset | Events live in a validated `String` column containing JSON documents; supports [object scopes and positional paths](#json-text-and-object-scopes). Mutually exclusive with `json_field` and `array_fields`. |
| `tagged_json_schema` | unset | Version 3 tagged JSON decoder descriptor exported by `rsigma-data native-schema`. With this option, `json_string_field` names the physical column; SQL restores its logical document before applying predicates. See [tagged storage](../rsigma-data/README.md#version-3-tagged-native-json). |
| `tagged_json_storage` | `json` | Physical carrier for `tagged_json_schema`: `json` requires `JSON`, `text` requires `String` (including encoded Iceberg payloads). Both preserve the same logical contract. Tagged conversion requires `output_format_json_quote_64bit_integers=0`; conflicting overrides are rejected. |
| `array_fields` | unset | Comma-separated flat columns declared as scalar arrays, for example `tags,EventIDs`. The execution host must validate the source schema before dispatch. Incompatible with both JSON profiles. |
| `keyword_field` | unset | Column searched by keyword detections, such as a raw `message` column; see [Keywords](#keywords). |
| `object_storage_cluster` | unset | Antalya swarm cluster: appends `SETTINGS object_storage_cluster = '<name>'` so scans of Iceberg/Parquet data run on the swarm. |
| `settings` | unset | Extra query settings as comma-separated `name=value` pairs, for example `settings=use_iceberg_metadata_files_cache=1,max_threads=8`. Numbers and booleans are emitted bare, anything else quoted. Setting names must be identifiers. |
| `alert_table` | unset | Target table of the [`materialized_view`](#materialized_view) format (`TO <table>`). |
| `correlation_method` | unset | `sliding`, `tumbling`, or `session`, overriding each correlation rule's own `window`. |
| `gap` | unset | Default session gap (for example `5m`) when a session window is requested and the rule declares none. |
| `allow_approximate_session` | `false` | Explicitly permit session SQL that drops oversized sessions instead of splitting them. This approximation is unsuitable for publishing qualified alerts. |

Identifiers that are not plain (`[A-Za-z_][A-Za-z0-9_]*`) are backtick-quoted with backslash escaping, so any field or table name is safe to emit.

Malformed cardinality policies, evaluation times, gaps, session opt-ins and settings return typed
configuration errors. The compatibility constructor `from_options` retains these
errors; execution hosts should call `validate_options` before authorization.
Conversion also checks them, so invalid values never silently select a default.

Every generated query requires `precise_float_parsing = 1` for evaluator-compatible
numeric string parsing, including subnormal values. Supplying a disabling value
returns `ConfigurationError::ImpreciseFloatParsing`; explicit `1` and `true` are
normalized to `1`. Settings also remain on materialized-view SELECTs when later
inserts use a different session setting. Transport integrations use
`ClickHouseBackend::take_query_settings` for detection-only collections and
`take_correlation_query_settings` when correlations are present. They must
forward all returned settings on every execution. The [Antalya runner](../rsigma-antalya-runner/README.md)
does this through `antalya-rs` and accounts for effective settings in its limits.

Correlations default to `optimize_group_by_function_keys = 0` and
`optimize_and_compare_chain = 0`. These avoid two costly analyzer rewrites on
nested expression graphs in the qualified Antalya engine. They do not increase
time or memory limits. Explicit backend options override these planning defaults;
the runner also accepts host overrides of implicit defaults. Conflicting explicit
backend/host settings and overrides of required numeric semantics remain refused
before authorization. Detection-only query defaults are unchanged.

## Modifier mapping

In this table, `text_expr(field)` denotes the emitted inline scalar conversion
expression, not a server function to install. It preserves strings and NULL,
formats physical Float64 and promoted Float32 values like the evaluator, and
preserves the exact decimal text of UInt64 values.

| Sigma modifier | ClickHouse SQL |
|----------------|----------------|
| equality | Unicode-lowercased scalar text compared with the lowercased literal; case-free exact values can skip folding. Leading zeroes in a string rule value remain significant on typed columns. |
| `contains`, `startswith`, `endswith` | `position`, `startsWith` and `endsWith` over Unicode-lowercased text and literal needles. Qualified flat String `contains` uses escaped `LIKE` so the text index can recognize the predicate. `%`, `_` and backslashes in a plain value stay literal. |
| `contains` list | `multiSearchAny(lowerUTF8(text_expr(field)), ['a', 'b', ...])` with Rust-lowercased needles, one call per 255 values. Large lists share text conversion and lowercase across chunks. |
| `cased` | Plain strings skip lowercase; wildcard patterns skip simple case folding. |
| wildcards `*`, `?` | `LIKE` after explicit `translateUTF8` simple case folding of values and pattern literals. The mapping comes from the evaluator’s Unicode regex tables and is shared across large lists; anchors follow the substring modifier. |
| `re` | `match` for RE2-compatible expressions; a bounded SQL automaton for Unicode, directional and CRLF assertions. Both use the evaluator’s parsed Unicode classes, case folding and inline flags. Syntax and compilation-budget errors remain typed. |
| `cidr` | `toIPv4OrNull(text_expr(field)) BETWEEN toIPv4('lo') AND toIPv4('hi')` (or `toIPv6OrNull` / `toIPv6`), with the range computed at conversion time. `isIPAddressInRange` is not used because it throws on a value that is not an address, failing the whole query. |
| number, `lt`, `lte`, `gt`, `gte` | Integer literals use checked Int64/UInt64 parsing and an Int128 comparison, falling back to a Float64 comparison for fractional or exponent values. The comparison branches remain separate to preserve all Int64/UInt64 bits, including near 2^53. String parsing preserves signed underflow/overflow and rejects non-Rust syntax; invalid strings do not match. Physical Float64/Float32 values retain their bits; float rule literals (including parsed NaN/infinities) use `reinterpretAsFloat64(toUInt64(bits))` to avoid SQL decimal-parser rounding; floating-literal equality follows the evaluator's absolute epsilon tolerance. |
| boolean | Case-insensitive `true`/`1`/`yes` and `false`/`0`/`no`, matching the evaluator. |
| `null` value | `field IS NULL` |
| `exists` | `field IS NOT NULL` / `field IS NULL` |
| `fieldref` | Default comparison uses scalar text and `lowerUTF8`; `contains`, `startswith`, `endswith` use `positionUTF8`, `startsWith`, `endsWith`. JSON-text and qualified native profiles preserve presence and compare typed values for cased exact equality (including null/null). Native JSON scalar references also retain their types; arrays and objects require the JSON-text or qualified native profiles. Raw flat columns retain their legacy text comparison; `cased` drops `lowerUTF8`. |
| `neq`, `not` | `NOT ifNull(expr, false)` |
| keywords | see [Keywords](#keywords) |

Plain case-insensitive matching and `fieldref` use `lowerUTF8` on the pinned
Antalya engine. Engine regressions compare every Unicode scalar and the contextual
sigma classes with Rust's lowercase implementation. This qualification does not
extend automatically to other engine/toolchain versions. Wildcards use regex case
folding, which intentionally differs from lowercase (for example, final sigma).
Wildcard strings do not expand into regex ranges or inherit the `re` pattern-size
limit. Folding preserves one Unicode scalar per scalar, retaining `?` and newline
semantics. Only equivalence classes used by the literal pattern are emitted.

A comparison on a missing field is NULL, and `NOT NULL` is still NULL, so a plain `NOT` would drop an event Sigma matches: `selection and not filter` must match when the event lacks the filtered field. `ifNull(expr, false)` makes the negation true for it. `IS NOT TRUE` would do the same, but older ClickHouse releases lack it.

Array object scopes and positional paths require the [JSON text profile](#json-text-and-object-scopes)
or a tagged native JSON descriptor; flat columns and untagged native JSON refuse these constructs.

Numeric text conversion expands shortest scientific notation (`1e-7` becomes
`0.0000001`) and resolves decimal ties to match Rust Display. It preserves negative
zero and normalizes `NaN`. String, regex, field-reference and grouping predicates
share this representation. Numeric predicates extract the physical float directly
instead of reparsing its printed value. Native/JSON scalar and array regressions
cover large integer boundaries, subnormal values, Nullable and LowCardinality
wrappers, and explicit JSON path types. Separate Float64/Float32 bit-pattern
field-reference checks exercise the text conversion against Rust's formatting.

Native Int8–Int64, UInt8–UInt64 and Float32/Float64 predicates select a direct
typed path using the physical column type, including Nullable and LowCardinality
wrappers. The query analyzer discards text parsers and Dynamic boxing from this
path. Integers widen to Int128 without rounding; float comparisons keep their
original bits and literal-specific semantics. Strings, Dynamic/JSON values and
other physical types retain the general coercion path. See the
[measured comparison](performance.md).

Numeric strings use the evaluator's integer-first parsing. Decimal underflow is
signed zero and overflow is signed infinity; NaN satisfies no numeric comparison.
For a floating rule literal, equality uses absolute `f64::EPSILON`, so infinity
is not equal to itself under that operation. Ordering comparisons still retain
infinity's normal meaning. These semantics also apply inside scalar arrays,
JSON-text object scopes and positional paths. Numeric keyword matching retains
the separate limitations described below.

Numeric terms in `AnyOf` and `AllOf` lists share SQL conversion expressions instead
of duplicating the numeric parser for every literal. Integer and floating literal
lists remain separate to avoid rounding large integers. `AnyOf` requires one
matching value; `AllOf` permits different array members to satisfy its terms.
Mixed terms retain their own predicates; whole-item negation retains grouping.
Nested lists are combined only when their quantifiers agree. Host query size,
execution time and memory budgets still apply.

These guarantees start with the stored value. Query settings cannot repair bits
lost during ingestion; mixed numeric JSON arrays may already have promoted large
integers to Float64, and LowCardinality floating-point storage merges negative
zero with positive zero. Validate that storage preserves the intended evaluator value.
Native types that do not need float formatting use a constant type guard, allowing
the engine to eliminate Dynamic dispatch. A one-million-row String equality probe
on the pinned image reduced tracked query memory from 9,068,627 bytes before that
guard to 1,089,095 to 2,140,622 bytes across three runs. The one-row case increased by
about 1 KiB. A maintained regression executes the large case under a 4,000,000-byte
query limit. These are server query-tracker measurements, not client or server
process RSS; throughput and broader memory qualification remain open.

For lists over 255 contains needles, the
formatter is shared across chunks. A 20,000-needle regression decreased from
381,609 to 207,531 SQL bytes and executes under the pinned server's default query
size limit. This is a SQL-size measurement, not a process-memory measurement.

String alternatives with at least nine leaves also share canonical text inside
one scalar predicate. This includes exact, prefix, suffix and wildcard lists,
and nested alternatives from `windash`. The compiler borrows the IR and keeps an
iterator stack proportional to nesting depth; it does not clone the matcher tree.
`all` remains outside this rewrite because its terms may match different array
elements. Small lists retain their previous SQL shape.

The maintained large-list regressions check generated SQL size and execution
under the pinned engine's resource limits. Converter process RSS and server
query-tracker memory are different measurements; neither establishes transport
buffering costs or end-to-end runner throughput. See the
[optimization measurements](optimizations.md#what-the-measurements-establish) for the measured
large-list gains and their scope.

### Scalar arrays and schema profiles

For flat storage, declare native scalar-array columns with `array_fields`.
The backend emits `arrayExists` predicates over elements; `all` applies each
predicate to the array, and negation applies to the complete match. Empty arrays
match no scalar value. Native array columns are always present: they cannot
recover missing-versus-empty information already discarded during ingestion.

Before executing, pass authorized source metadata to
`ClickHouseBackend::validate_schema`. It rejects missing declarations, undeclared
array columns, scalar columns declared as arrays, nested arrays and unsupported
element types. Supported element types are String, Bool, signed/unsigned integers
through 64 bits, Float64, IPv4 and IPv6, optionally Nullable. This check is pure;
the host obtains metadata through its authorized Antalya client.

JSON mode handles scalars and scalar arrays dynamically, including mixed scalar
element types. Predicates traverse typed Dynamic values without serializing and
reparsing the array, preserving Float64 types and matches beside very large floats.
Storage-time promotion of mixed numeric arrays can still lose integer precision;
the converter cannot recover bits already discarded during ingestion. Nested JSON
arrays require a different profile and are rejected
by a runtime guard, even if an earlier element matched. The host must validate
JSON row shapes before dispatch and treat later schema drift as execution failure.
Qualified native scalar-array `fieldref` supports exact and string comparisons.
Array order, length and scalar member types are preserved, including null members;
state columns distinguish missing, whole-field null and empty arrays. Raw native
array references without a qualified contract remain refused. Native JSON
field-reference containers still trigger a runtime guard. JSON-text exact
`fieldref` supports arrays, objects and nested arrays, including scoped and
positional left operands with a root-referenced right operand. It preserves array
order, object key sets, nested types and case; object key order is irrelevant.
Only scalar default comparisons ignore case and compare scalar text. Missing
operands never match, including each other; explicit null matches explicit null.

Structured comparisons tag original string and numeric tokens before extracting
subtrees, avoiding numeric normalization while keeping object keys unchanged. Each comparison is limited to
ten descendant levels and 65,536 paired nodes, with the existing 4096-member array
and document-size limits. Duplicate keys and capacity excess fail execution. The
next frontier is checked before its nodes are read; no partial result is accepted
as a truncated comparison. These ceilings do not guarantee a query fits its
separate memory/time budget.

For `contains`, `startswith` and `endswith`, the left array is searched for a
matching scalar member (recursively in JSON-text). The right operand remains an
event-root scalar. Objects and null have no scalar text; right-hand arrays or
objects never match. JSON-text traversal uses the same depth, node and array
ceilings, checks every visited array even after a match, and preserves scalar
text formatting, including negative zero. It does not search inside object
properties unless the rule explicitly selects them.
The host must not publish partial results from a failed query.

### Regex compatibility

Regex translation uses the same pinned Rust syntax parser as the evaluator.
Unicode classes (`\w`, `\d`, `\s`, properties and class set operations) and
case folding become explicit ranges, avoiding RE2's different class definitions.
Dot/newline and multiline behavior are resolved before SQL rendering.

Unicode word boundaries (`\b`, `\B`), directional and half-word boundaries,
and CRLF-specific line assertions execute through a bounded SQL character
automaton. Its Unicode word table comes from the same pinned Rust parser; it does
not substitute ASCII or consume neighboring characters. Captures, alternatives,
nullable loops and repeated assertions retain Boolean match semantics. Compatible
expressions, including ordinary ASCII boundaries, keep the native RE2 path.
Look-around and backreferences remain rejected by the shared Rust syntax parser,
including during evaluator compilation. They are outside the metacharacters
defined by the [Sigma regex modifier specification](https://sigmahq.io/sigma-specification/specification/sigma-appendix-modifiers.html);
this is not a claim of arbitrary PCRE compatibility.

The assertion program permits at most 4096 states, 16384 graph edges and guarded
routes, and 65536 epsilon-closure processing/traversal steps during compilation.
Its generated expression shares the 128 KiB translation budget. Execution requires
valid UTF-8 and at most 1 MiB per evaluated value. The number of character positions
(including EOF) times `(guarded routes + character classes + 1)` must not exceed
8,388,608. These checks feed the character allocator directly, including when the
server disables conditional short-circuit evaluation. Excess input or work fails
the query; matching is never truncated. This path can cost more than native RE2;
host memory/time/query-size budgets still apply. The limits bound work and retained
state, not production throughput.

On the native RE2 path, counted repetitions above 1000, including nested products,
are decomposed into equivalent RE2-compatible pieces. Exact counts, bounded ranges and unbounded tails
retain Boolean match semantics, including alternatives and nullable operands.
Each emitted quantifier and nested product stays within RE2's limit of 1000.
Input and translated patterns each retain a 128 KiB size limit; large counts or
Unicode-heavy patterns can exceed that budget and return a typed `PatternSize`
error. A pretranslation budget of 64 Unicode/Perl class atoms prevents large
class-table allocations, including classes inside brackets. These expression
budgets do not replace the engine's memory and execution-time limits.

### NULL and absent fields

With flat columns, make event fields `Nullable` (or `LowCardinality(Nullable(String))`) so a missing field is NULL. A non-nullable `String` column stores a missing field as `''`, which matches `CommandLine: ''` and never matches `|exists: false`. A typed column, like ClickHouse's `JSON` type, cannot tell an explicit `null` from an absent field, so `exists` treats both as absent.

## Keywords

Keyword detections have different source profiles:

- **JSON text (`json_string_field`)**: searches individual string and numeric
  values recursively, excluding keys, booleans and null. A wildcard never spans
  two values. `all` terms may match different values; negation applies to the
  whole search. Qualified contracts search only the declared logical event,
  excluding physical IDs, clocks and undeclared raw fields.
- **Declared native columns**: qualification supplies the complete logical field
  set. String/integer/Float64 scalars and scalar-array members use the same
  matching and number formatting as JSON text, with explicit state guards.
  Booleans, nulls and physical metadata outside the contract are excluded.
  Missing columns, type mismatches (including empty arrays and nulls), invalid
  states, invalid UTF-8 strings and non-finite numbers are rejected; a match in another field cannot conceal an invalid input.
- **Explicit `keyword_field`**: searches that physical column using `ILIKE`.
  This restricted search is not accepted as a whole-event qualified contract.
- **Raw flat columns without a contract**: searches each physical column rendered as text. Boolean,
  container and numeric formatting parity is not yet qualified.
- **Native JSON**: searches serialized event text, including keys; wildcards can
  span fields. This legacy profile does not establish evaluator keyword parity.

By default, JSON-text and declared-native plain keywords use Rust Unicode lowercase, including
contextual final sigma and expanding lowercase characters. `cased` retains the
original case for both plain and wildcard keywords. Wildcards instead use the evaluator's
Unicode regex case folding, translated to explicit RE2 ranges. The two operations
are intentionally distinct. Numeric event leaves use serde JSON spelling, retaining
UInt64 integers, floating `.0`, signed zero and scientific notation. Numeric rule
literals use Sigma's own display spelling, including infinity and NaN as search
text. Production JSON parsing enables correctly rounded Float64 conversion;
previously rounded caller-provided values cannot recover discarded precision.

One shared traversal serves each keyword list. It visits 64 levels including the
root, matching the current evaluator's depth semantics; deeper leaves are ignored.
Documents are limited to 1 MiB, malformed JSON and duplicate keys are refused,
and overflowing non-finite JSON numbers are rejected. These are implementation
and data-contract boundaries, not claims that recursive keywords cannot be
expressed in SQL. Unlike other raw JSON-text predicates, keyword token tagging
also preserves the integer spelling `-0` and oversized integer tokens parsed as
finite Float64. Qualified ingestion retains its stricter integer range policy.

## JSON mode

With `-O json_field=data`, events live in a native `JSON` column and a dotted Sigma field is a JSON subpath: `process.name` becomes `data.process.name`, and a segment that is not a plain identifier is quoted (`` data.`Event ID` ``). Subcolumns are `Dynamic`. Scalar predicates decode JSON scalars and use element-wise matching for scalar arrays. Objects and null elements do not become string values. `null` and `exists` inspect the raw JSON path so an object container is not mistaken for an absent scalar.

```sql
CREATE TABLE security_events
(
    timestamp DateTime64(3),
    data JSON
)
ENGINE = MergeTree ORDER BY timestamp;
```

## JSON text and object scopes

Use `-O json_string_field=payload` for an event stored as original JSON text in a
`String` column. Keep timestamps and event IDs as physical columns. This profile
preserves object membership, explicit null presence and mixed numeric element
types. Values are read with their original types directly from the source
document, including date-like strings and floating-point leaves. `validate_schema` requires exactly `String` for the payload column.

With `sigma-version: 3`, supported selectors are `[any]`, `[all]`,
`[all_or_empty]` and `[none]`. Conditions within one block apply to the same
member; nested blocks and named sub-selections with boolean or `N of` conditions
are supported. Scalar bodies match members directly. An object or scalar
container behaves as a single member; missing/null containers behave as empty.
`all` requires a nonempty container; `all_or_empty` and `none` accept empty ones.
An explicit null field still satisfies `exists: true`.

```yaml
sigma-version: 3
title: Matching connection
logsource: {category: network_connection}
detection:
  selection:
    connections[any]:
      destination.port: 443
      destination.ip|cidr: 192.0.2.0/24
  condition: selection
```

Positional paths are zero-based (`connections[0].destination.port`); negative
indices count from the end. Out-of-range indices are absent. Exact flat keys
have precedence over traversal, and escaped brackets address literal keys.
Implicit traversal across arrays is refused at execution: use explicit scopes
or indices. Field references inside scopes compare the selected member's
left operand with the right operand in the event root, including nested scopes.
Cased equality retains scalar type identity; missing operands never match and
explicit null equals explicit null. Other field-reference string operations use
the evaluator's scalar text coercion and recurse through left arrays. Exact
array/object references preserve structure; string operations ignore objects
and require a scalar right operand, as described above.
Whole-event keywords use the recursive value search described in [Keywords](#keywords).
Ordinary scalar predicates retain the existing modifier and numeric limits.

The profile limits a document to 1 MiB, each traversed array to 4096 members,
paths to 32 navigation operations, nested scopes to ten levels and conversion
to 2048 alternative paths. Complex rules can reach the host query-size limit
before those maxima. Malformed or
non-object document roots and duplicate keys on accessed objects fail predicates
that read the payload. A keyword-only rule using a physical `keyword_field`
does not inspect the payload.
Hosts must validate ingestion and enforce query-wide time, memory and row budgets;
these checks do not establish a global ingestion quarantine. Null and missing
remain distinct. Integer tokens outside Int64/UInt64 are admitted through the
same finite Float64 conversion as the RSigma JSON reader. The integer spelling
`-0` retains its floating-point negative-zero identity. Documents requiring
these conversions use a normalized internal representation for predicates;
correlations share that validation across the fields read from each source.
Physical-only predicates and counts do not read an unused payload. Full
correlation display retains the original source bytes. Invalid JSON and
nonfinite numeric overflow are still refused. Floating-point values use
Float64; arbitrary-precision numbers are not provided.

The profile requires `short_circuit_function_evaluation = 'disable'` so a
successful predicate cannot hide a later path guard. Generated queries include
this setting; `take_query_settings` transfers it to the host together with
`precise_float_parsing = 1`. Conflicting overrides are refused.

The `rsigma-data` version 2 JSON-text contract qualifies this profile and carries
it through runner source scans. Version 3 tagged JSON restores the same logical
document from native `JSON` or encoded `String` storage before applying these
predicates. See [data contracts](../rsigma-data/README.md) for ingestion, shape
validation and the Iceberg export path.

## Antalya: Iceberg tables and swarms

On Antalya, an Iceberg catalog is attached as a `DataLakeCatalog` database, and its tables are named `namespace.table`. Point `database` at the catalog and `table` at the Iceberg table, and add the swarm cluster:

```bash
rsigma backend convert rules/windows -t antalya \
  -O database=ice -O table=security.process_creation \
  -O object_storage_cluster=swarm \
  -O settings=use_iceberg_metadata_files_cache=1,use_parquet_metadata_cache=1
```

For standalone queries on Antalya 26.6.8.20004, include
`optimize_move_to_prewhere=0` in the settings list when an Iceberg snapshot
may contain equality deletes. The source-bound runner applies this setting
automatically. [Equality-delete behavior](iceberg-read-pin.md#equality-deletes)

Per-logsource routing works through pipelines (`set_state` of `table` / `database`) or the per-rule custom attributes:

```yaml
custom_attributes:
    clickhouse.database: ice
    clickhouse.table: security.process_creation
```

Settings are appended to the outermost query only, so correlations that embed detection queries carry one `SETTINGS` clause.

## Output formats

### `default`

One `SELECT` per rule, `;`-terminated in the CLI output so the file runs with `clickhouse-client --multiquery`.

Detection pipelines can set `query_expression_template`. It expands `{query}` as
the converted predicate and `{table}` as the resolved quoted table expression.
`{rule.title}` and `{rule.id}` expand to complete escaped SQL string literals:

```sql
SELECT *, {rule.title} AS sigma_title, {rule.id} AS sigma_id
FROM {table} WHERE {query}
```

For a full scan with one detection and a scalar match count,
the [count pipeline](../tests/performance/detection-count.yml) renders
`SELECT countIf({query}) AS matches FROM {table}`. From the repository root,
pass `-p tests/performance/detection-count.yml` to `rsigma backend convert -t clickhouse`.
When a detection predicate can skip Iceberg files or Parquet row groups, use
the [filtered-count pipeline](../tests/performance/detection-count-filtered.yml)
to generate `SELECT count() AS matches FROM {table} WHERE ({query})`. For
example, an integration that supplies the observed integer type can prune a
clustered range. Check the generated predicate against the target snapshot
using query-log counters such as `ParquetReadRowGroups`. A generic numeric
predicate can scan every row group even on a sorted field. Both pipelines
return one count, including zero.
Use the ordinary event query for matching identities or payloads.

Placeholders are expanded once, only from the original template. Braces inside
inserted predicates, identifiers and metadata remain data. Put supported
placeholders outside SQL quotes and comments; old forms such as `'{rule.title}'`
are rejected with `TemplateError::QuotedPlaceholder` and must remove their outer
quotes. An ID placeholder requires a rule ID. Unknown placeholders, including
ClickHouse typed parameters such as `{tenant:String}`, remain unchanged.

Templates are limited to 64 KiB and their rendered output to 1 MiB. Allocation
failures retain typed sources. Unterminated quotes/comments, NUL and dollar-quoted
forms are rejected explicitly. Templates are trusted SQL configuration, not a SQL
authorization mechanism. Correlation-source templates remain unsupported because
they may remove required fields.

### `view`

Condition lists are combined with OR into one query per rule, so an event matching
several alternatives appears once. Single-rule view names remain stable. Batch
output rejects collisions between generated view names; assign distinct stable
rule IDs when titles sanitize to the same name. Consumers deploying individual
queries must also enforce uniqueness across their deployment registry.

`CREATE OR REPLACE VIEW sigma_<id> AS SELECT ...` per rule (and per correlation). Views are created in the current database, since a `DataLakeCatalog` database is read-only.

### `materialized_view`

For MergeTree sources: a materialized view evaluates the rule on every inserted block and stores matches with the rule's id, title and level. This abbreviated shape omits the scalar-conversion expression around `Image`:

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS sigma_1a2b TO sigma_alerts AS
SELECT '1a2b' AS sigma_rule_id, 'Whoami' AS sigma_rule_title, 'high' AS sigma_rule_level, *
FROM security_events WHERE Image ILIKE '%whoami.exe'
SETTINGS precise_float_parsing = 1
```

With `-O alert_table=sigma_alerts` every rule writes into one alerts table (columns are matched by name); without it each view gets its own `ENGINE = MergeTree ORDER BY tuple()` storage. Iceberg tables do not trigger materialized views, and correlation rules are rejected in this format because a materialized view only sees one inserted block at a time.

`IF NOT EXISTS` does not update an existing rule definition. Deployment consumers
must track the rule revision and explicitly reconcile changed definitions, stored
hits and historical backfill before resuming evaluation.

The pinned bearer-server test exercises ordinary-view replacement, inserts into
MergeTree sources, stable rule metadata, and the fact that `IF NOT EXISTS` leaves
an existing materialized-view definition unchanged. It places a new revision in
a separate writable database, populates pre-cutover history with an explicit
disjoint scan, and retires the old view. The fixture's insertion boundary is
deterministic. A production manager must coordinate concurrent ingestion and
retain provenance and prior published alerts; the converter does not perform
that coordination. Materialized-view rows remain optional hit inputs to durable
publication, not already deduplicated public alerts.

### `sliding_window`

`event_count` correlations as per-row window functions (see below); other rules render as in `default`.

## Correlations

Physical correlation clocks retain signed microsecond precision and reject
unsupported types or finer precision. For non-nullable physical columns, a
schema-constant guard and `CAST` expose compatible time predicates to MergeTree
primary-key pruning. Nullable logical-clock fallback keeps its separate contract;
index use still depends on the table's ordering and predicate selectivity.

Rules may declare `rsigma.timestamp_field` to use the evaluator's logical event
clock. String declarations are processed in collection order (detections, then
correlations); each new name is prepended to the default priority list
`@timestamp`, `timestamp`, `EventTime`, `TimeCreated`, `eventTime`. Repeated names
keep their existing position. Unreferenced declarations also participate.
Non-string declarations have no effect, as in the evaluator.

The first parseable value wins. Integers/floats are seconds, or milliseconds when
the absolute value exceeds 10^12; fractional seconds round down, including before
1970. Strings use the pinned evaluator's RFC3339/naive UTC date syntax, calendar
range and leap-second handling. Numeric strings are not epochs. Missing, null,
boolean and container values fall through to the next candidate. Timestamp
strings are limited to 1 MiB. Priorities have at most 64 unique names of 256 bytes.
Flat profiles require complete `timestamp_schema` metadata. An exact literal key
wins, including explicit null; only its absence enables signed array-index
navigation. Nested array indices and escaped brackets are supported, with at most
31 indices after the root and 4096 members per traversed array. Dotted flat keys
do not act as nested object prefixes. Optional nullable/array literal keys need
state metadata when their absence enables navigation; erased missing/null states
cannot be recovered. Qualified mappings retain logical paths separately from
physical column names. Malformed escaped paths also retain the evaluator's
root-presence prerequisite; explicit null counts as present. Native DateTime
values, including array leaves, accept
precision through microseconds and reject physical type drift.
Raw `json_field` logical clocks are refused: native JSON inference can erase the
original date text and field-path distinctions. Use retained `json_string_field`
or a tagged JSON data contract for faithful extraction, including indexed paths.

`timestamp_fallback=skip` excludes an event from correlation updates when all
candidates fail. `evaluation` uses the captured `as_of_unix_micros`, rounded down
to seconds (query-stable time for standalone SQL without `as_of`). This is not a
reconstruction of the daemon's per-arrival wall clock. Use `recorded:<column>` to
replay retained processing times from a non-null DateTime/DateTime64 column.
A selected fallback outside the evaluator's calendar fails explicitly. Logical clocks
use whole seconds; profiles without timestamp metadata keep their existing
physical microsecond clock. Original event fields and displayed bodies are
preserved.

Correlation timestamps must use non-null `DateTime` or `DateTime64` with precision at most six. The host validates authorized source metadata with `validate_correlation_timestamp`; the generated SQL also rejects incompatible types to detect schema drift. Accepted timestamps are normalized to `DateTime64(6, 'UTC')`. Sliding row windows order by signed epoch microseconds, including dates before 1970, and durations are scaled with checked arithmetic. Nanosecond inputs are rejected instead of silently truncated.

The supported scalar correlation profile includes: `event_count`, `value_count`, `value_sum`, `value_avg`, `value_percentile`, `value_median`, `temporal` and `temporal_ordered`. Aggregate types read the referenced rules' detection queries through a `combined_events` CTE; temporal types tag each referenced rule's query with a `rule_name` literal and `UNION ALL` them, so no pre-tagged table is needed.

| Method | Query shape |
|--------|-------------|
| `sliding` (default) | aggregate over the inclusive interval `[as_of - timespan, as_of]`, grouped by `group-by`. With `-f sliding_window`, `event_count` uses ordered prefix counts and a strict ASOF history lookup to count each row's inclusive trailing window. |
| `tumbling` | UTC epoch-aligned buckets computed in signed microseconds. `correlation_bucket` is the bucket start as an Int64 epoch-microsecond value, including before 1970. |
| `session` | Exact greedy splitting when the gap from the previous hit or span from the session start exceeds its limit. Equality stays in the session. Returns one final aggregate per qualifying session. `allow_approximate_session=true` retains the explicitly warned approximation that drops oversized sessions. |

All methods exclude events later than `as_of_unix_micros`, or `now64(6, 'UTC')`
when that option is omitted. Per-row counts anchor at each event time; tumbling
and session queries evaluate all source history up to
that upper bound. The execution host must bound its source interval with the
required lookback. A fixed clock does not freeze the data: repeatable replay also
requires a stable source snapshot. A late event deliberately changes recomputed
results when the source changes.

Correlation trailing windows include both endpoints. Checkpoint traversal is a
separate host contract, normally half-open intervals; advancing a checkpoint must
not silently exclude a correlation's lower-bound event.

Exact sessions sort unique microsecond timestamps per group and compute starts
with a bounded fold, then retain all original detection hits and contributions.
At most **4096 distinct timestamps per group in the queried history** are accepted;
4097 or more aborts execution rather than truncating. This bounds per-group fold
work; total reads, groups, memory and execution time still require host limits.
A source interval beginning halfway through a session changes its anchor; the
caller must include complete preceding session history for exact replay.

The SQL result contains final session aggregates, including historical sessions,
not every intermediate streaming emission. For example, hits at 0, 6 and 12 seconds
with `gap: 10s` and `timespan: 10s` form sessions of two hits and one hit. Restrict
`last_seen`/`session_id` when selecting one session. `session_id` is the one-based
ordinal within its group and input history, not a durable global identity.

Exact numeric correlations parse decimal values and case-insensitive `NaN`, `Inf`
and `Infinity` spellings, with optional signs, like the evaluator;
missing, null, boolean, container and invalid-string inputs are excluded from the
accumulator. Distinct sessions exclude missing/container keys but retain explicit
null keys where the storage profile preserves them. Every group-valid detection
still participates in state resets and contribution evidence. Only retained values
establish or advance `first_seen` and `last_seen`; excluded hits cannot bridge a
gap or extend the span. An expired state resets even when the triggering hit is
excluded. Subsequent excluded hits share that empty epoch until a valid value
establishes its anchors. Empty count/sum/average epochs have value zero (negative zero for sum) and NULL
anchors; empty median/percentile epochs emit nothing. Scheduled publication
excludes unanchored epochs because they have no finite closure.

Decimal overflow becomes signed infinity and underflow preserves signed zero.
Nonfinite inputs still establish session anchors. Median/percentile calculations
use only finite values; a session containing only nonfinite numeric inputs has
anchors but no median/percentile result. Sum/average retain those inputs and the
evaluator's arithmetic. Invalid strings remain excluded; they are never replaced
by zero. Unexpected failure of the guarded decimal parser aborts execution. Exact numeric sessions allow at most **16,384 original hits per session**,
including excluded inputs, and refuse larger sessions. Sum and average replay values by timestamp,
then textual event identity. Conflicting values at the same timestamp/identity
are refused unless an order-independent result is proved: at most two numeric
inputs, or finite inputs whose common binary scale makes every partial sum exact
and finite. Equal tied values also remain supported. Supply `event_id_field` to
disambiguate other simultaneous values; its textual order must match the replay
contract. This proof is sufficient, not exhaustive. Median and percentile use
the evaluator's Float64 arithmetic; percentile ranks above 100 are clamped to 100.
Infinite computed aggregates participate in comparisons. A NaN aggregate satisfies
no threshold, including `neq`. Numeric `eq`/`neq` use the evaluator's absolute
`f64::EPSILON` comparison. Arrow preserves Float64 infinities; the runner serializes
nonfinite aggregate values as explicit strings (`"Infinity"`, `"-Infinity"`,
`"NaN"`) rather than silently emitting JSON null.
An incomplete `temporal_ordered` window has aggregate zero for threshold rules,
which can satisfy `eq: 0` or `lte: 0`; boolean conditions still require their
expression and a complete ordering. Gaps outside signed 64-bit seconds are refused.
Approximate sessions remain excluded from qualified preparation.

`value_sum`, `value_avg` and the percentiles require exactly one value field.
Sliding and tumbling numeric windows and numeric chain intermediates use the same
guarded decimal parser and evaluator arithmetic as exact sessions. Sum starts at
negative zero; an empty average is positive zero. Percentiles discard nonfinite
values, preserve signed-zero ordering, default to rank 50 and clamp ranks above
100. Sliding/tumbling sum and average apply the same event-order check described
above. They retain every numeric occurrence without the session hit cap; host
memory/time budgets still apply. An empty source never produces an alert.

`value_count` supports multiple fields with UTF-8 byte-length-prefixed scalar
components, so embedded separators cannot merge distinct tuples. Scalar rendering
follows the evaluator: explicit null and the literal string `"null"` share a key.
JSON-text and state-column profiles exclude missing values; a composite key is
excluded if any component is missing or is a container. Qualified native columns also support
required nullable values and optional nonnullable values. Columns that permit
both missing and null need explicit state metadata. Raw native conversion without
presence metadata treats NULL as present null. Native JSON still requires non-null
scalar inputs, because that storage loses the missing/null distinction. JSON-text
arrays/objects and declared native arrays do not contribute a distinct key; they
are not flattened or serialized. Only a whole-field null contributes `"null"`.
Excluded values still trigger evaluation of retained state in supported chains.
In exact sessions, excluded distinct inputs can reset expired state but cannot
establish or extend accumulator anchors. The execution host must validate the
profile before dispatch.

`temporal_ordered` checks the order with one `min(if(rule_name = ..., timestamp, NULL)) OVER (PARTITION BY ...)` step per referenced rule.

Detection `fields:` projections affect displayed results only. Internal correlation sources project a common column order: timestamp, scalar grouping keys, scalar aggregate values and detection identity. Group aliases resolve against the detection ID and name before the UNION, so sources may have different column orders and unrelated fields. Missing, null and container group keys are excluded. Native arrays still resolve their physical columns and validate state metadata before exclusion.

Two distinct detections matching one event contribute two hits, as in the evaluator. Referencing one detection by both ID and name contributes only one hit. Ambiguous detection references are rejected. Group labels must be unique and must not collide with generated output names (`rule_name`, aggregate labels, window/session labels, `first_seen`, `last_seen`) or the internal `__rsigma_` / `__step_` prefixes; conflicting labels return `CorrelationError::ConflictingGroupLabel`. Use a group alias to rename a conflicting source field. This does not deduplicate hot/cold copies of a logical event; the execution source must handle that before correlations.

The experimental `sliding_window` result contains the group labels,
`correlation_timestamp`, `correlation_event_id`, `rule_name` and
`correlation_event_count`. It no longer includes arbitrary source event columns;
hydrate payloads separately if required. Counts replay events in canonical order:
event time, textual event ID, then referenced detection identity. This is event-time
replay, not reproduction of arbitrary arrival order. A prefix count and a strict
ASOF lookup below the window's lower endpoint preserve inclusive bounds without
counting later peers at the same timestamp.
The lower cutoff uses an explicit saturating Int128 comparison, avoiding the
pinned Antalya build's compiled `greatest(Int128, Int128)` result defect.

Configure `event_id_field` for replayable alert processing. With it, missing IDs
and duplicate `(event ID, detection identity)` pairs fail the scan, so hot/cold
copies must be deduplicated beforehand. Without it, equal timestamps within a
group fail explicitly; unique timestamps remain supported and the output event
ID is NULL. Group labels cannot use `correlation_event_id` either.

Custom `query_expression_template` pipelines are rejected for correlation inputs because an arbitrary template may remove required columns.

Every referenced detection must convert successfully in the same collection. Missing or malformed query state and unresolved correlation references or unsupported chain profiles return a typed `CorrelationError`. They never fall back to scanning all events or an inferred tagged-hit table. Temporal and temporal-ordered correlations support nested `and`, `or` and `not`
conditions over declared rule references. Temporal ordering still requires the
sequence declared by `rules`. The patched evaluator and SQL also support temporal
selectors (`1 of them`, `all of a*`, `N of ...`) over distinct declared references.
They count presence rather than event multiplicity, preserve hidden-name selector
conventions, and treat an empty selection as false. This is an RSigma extension;
undeclared literal references remain errors. Expression references keep the evaluator's literal
ID-or-name identity; listing the same detection under two aliases does not turn
one recorded hit into hits under both aliases.

### Chained correlations

The collection converter replays intermediate event counts, temporal/ordered-temporal
conditions, distinct counts and numeric aggregates (sum, average, median and
percentile), then feeds their occurrences into any of the eight correlation
kinds. Intermediate and final rules may combine detections and child correlations
from different propagation depths. Child occurrences expose their logical group
fields, typed numeric metric and retained original-event fields. The default
metric names are the child's correlation type and `sigma_metric`; field-mapping
pipelines retain their explicit aliases. A group field takes precedence when
its name collides with a metric name.
For example, a failed-login count can precede a successful-login detection in an
ordered temporal rule. Declare every dependency in the converted collection;
dependencies are resolved independently of document order. Within one event,
detector declaration order and child dispatch order are preserved, including
transient temporal conditions with negation.

Intermediate rules are evaluated after each input hit in timestamp and textual
event-ID order. Each satisfied condition emits one occurrence at the triggering
hit's timestamp, carrying that hit's ID. Multiple matched detections contribute
separately to the intermediate aggregate; each fired child is propagated at most
once per emitted group, physical event and propagation wave. Event-count and
temporal parents consume one occurrence per projected parent group. Numeric and
distinct parents read the selected child metric, group value or original field.
When original fields are needed, fields in one composite input come from the
same original event; different events never supply separate tuple components.
Missing or container values retain the ordinary scalar exclusion semantics.
Sliding, tumbling and exact
session windows are supported at each level. As with ordinary SQL correlations,
the final query returns window aggregates; it does not return every transient
root alert from streaming replay. Root tumbling/session results may include
historical windows.

This bounded profile requires:

- A fixed `as_of_unix_micros` and `event_id_field`, with complete preceding input
  history. Detection queries discard future rows before replay validation.
- Parent group fields resolve through child groups, metric aliases and original
  event fields. Fields may be reordered or renamed; separate child groups that
  merge into one parent still contribute separately. Missing group values exclude
  that projection. Detection field mappings remain supported.
- Unique detection/event pairs, nonempty event IDs of at most 1024 bytes, and
  signed event times at microsecond precision. Pre-epoch tumbling windows align
  downward to epoch multiples, including across zero. One event ID must have one
  timestamp within a group. Duplicate copies fail execution. The production Rust
  daemon still uses whole seconds; subsecond SQL qualification uses an explicitly
  scaled integer-tick oracle and independent expected boundary results.
- At most 4096 hits per intermediate input group or directly referenced root
  detection group, ten correlation levels including the root, and 64 intermediate
  nodes per root. Overflow raises an error instead of truncating data. Host query
  time and memory budgets still govern the number of groups and total query work.

With `correlation_evidence_limit`, roots return canonical original detection
contributions, including through nested numeric/distinct and temporal children.
Repeated paths through a shared child do not duplicate one original contribution.
Within each replay group, conflicting event clocks, identities or projected payloads fail the scan, as does
an exceeded evidence limit. Computational contributions are independent of
the daemon's displayed-event mode and display cap. Preserving original fields
and bodies has a memory cost; these correctness checks establish no capacity
or throughput guarantee.

Cycles, ambiguous identities, unknown runtime attributes, `clickhouse.*` overrides
inside replay collections and approximate sessions are rejected. The
`correlation_method` override applies to every correlation node. Supported
`rsigma.suppress` and `rsigma.action` controls require `correlation_events` for
roots; default/view output remains a checkpoint aggregate. References resolve against declared IDs or names, never
titles; distinct declarations remain distinct even when they share an unused ID.
Child IDs and names resolve to the same identity. Repeating either spelling
contributes one occurrence per emitted group, event and wave. Temporal identifiers
and selectors use this same identity; selector patterns match declared references
before counting distinct resolved rules. Conflicting field aliases for the same
child are rejected. When a temporal condition is omitted, its default requires all
resolved child identities; an explicit numeric threshold keeps its stated value.
Use `default`, `view` or `correlation_events`.
A single-rule conversion call has no dependency context; use collection conversion
or qualified runner preparation. `rsigma-data` propagates incompatible child
contracts to their parents.

Complex JSON-text chains can exceed the server's default parser limits before
execution. The functional matrix uses a 2 MiB SQL input limit and a 250,000-node
parser AST limit, with 700 MB query memory and a 45-second process deadline.
These are explicit test-host budgets; the runner independently admits at most
1 MiB per prepared query. Execution hosts must configure parser admission before
submitting SQL. Increasing a parser ceiling does not establish throughput or
remove runtime resource limits.

### Per-trigger correlation output

Use collection conversion with `-f correlation_events` to emit every satisfied
root evaluation, for ordinary correlations and chains. Direct sliding event counts
without active runtime controls, retention, evidence or event display use prefix
counts and strict ASOF subtraction. They preserve replay's complete dispatch
order, output columns, identity validation and 4096-input group ceiling.
Other profiles use bounded replay, including chained inputs, distinct/numeric/
temporal correlations and tumbling/session windows.
Explicit join algorithms outside `hash` and `full_sorting_merge` also retain
replay; this choice survives transferring settings to the execution host.
Hosts using a non-default join policy must pass that policy in backend settings.
The runner requests complete contribution evidence for publishable correlations;
this direct-count specialization does not apply to that output contract.
The format requires a fixed `as_of_unix_micros`, an `event_id_field` and complete
preceding source history. Rows after the fixed clock are excluded before replay.
Detection queries retain their ordinary SELECT output.

Rows contain the declared groups, `correlation_timestamp`, `correlation_event_id`,
`correlation_value`, `correlation_wave`, `correlation_order` and
`correlation_dispatch`. Dispatch is a deterministic textual encoding of the wave
and routing order. Include it with the rule revision, group, event ID and clock
in alert identity: one physical event can trigger several distinct root alerts.
Intermediate propagation still deduplicates each child group/event/wave.
With `correlation_evidence_limit`, `__rsigma_contributions` carries the complete
original detection evidence for that particular alert.

`rsigma.suppress: 3s` suppresses another alert in the same group for three seconds;
state continues to accumulate. `rsigma.action: reset` clears that group's state
only after an emitted alert. Suppressed or unsatisfied evaluations do not reset
state. The collection's declaration-order defaults and explicit per-correlation
overrides follow the evaluator. Unreferenced declarations can set these defaults.
Malformed values and unsupported attributes are refused. Suppression and reset
need complete replay history; restarting a scan at an arbitrary recent cutoff
cannot reproduce their retained state.

`rsigma.max_group_entries: '128'` limits the computational state of that
correlation group. Sliding and tumbling windows keep the newest entries. Session
windows keep the first entry as their span anchor and the newest remaining
entries; a cap of one keeps only the anchor. Temporal correlations apply the cap
to each referenced rule separately. Zero is clamped to one, matching the Rust
evaluator. The value must be an unsigned integer string; malformed values are
typed conversion errors. This per-rule attribute does not set a collection default.

Truncation changes the aggregate and its computational contributions together.
It is distinct from a displayed-evidence limit: retained evidence is never
silently shortened to fit an output budget. A non-published child can use this
policy beneath a `default`/`view` parent. A capped root requires
`correlation_events`; checkpoint output refuses the policy explicitly.
The independent 4096-input replay ceiling still applies, including inputs later
evicted by the policy; increasing the policy cap does not raise that admission
budget. Unknown runtime attributes remain refused.

`rsigma.correlation_event_mode` selects `none` (default; aliases `off`/`false`),
`full` (`true`) or `refs` (`references`), case-insensitively.
`rsigma.max_correlation_events: '10'` sets its independent last-N display cap
(default 10, zero becomes one). Both settings belong to the individual rule.
Active root display requires `correlation_events`. Discarded child display never
changes parent computation or requires original bodies for an otherwise disabled root.
Direct display retains matching dispatches, including duplicate dispatches and
inputs excluded from numeric computation. Chained display uses deduplicated
computational originals in canonical replay order. Window resets and emitted
reset actions clear direct display; suppression continues accumulating it.

Full output adds `correlation_events` as JSON-text bodies; refs adds
`correlation_event_refs` as `(timestamp Int64, id Nullable(String))` tuples, with
microsecond timestamps. References use the first present top-level field among
`id`, `_id`, `event_id`, `EventRecordID`, `event.id`; null/container/boolean values
produce no ID and stop fallback. Empty strings remain valid logical IDs.
Standalone callers must supply globally unique physical event IDs: replay checks
are bounded per group and do not detect conflicting bodies in disjoint groups.
Frozen runner scans additionally validate identities across their entire source.
Active display reserves both display output names against root grouping aliases.

Both modes require authoritative original JSON text: a non-tagged
`json_string_field`, or `correlation_event_field` naming a declared exact `String`
column alongside physical/native JSON fields. Originals are bounded to 1 MiB
per event. Lossy projections cannot reconstruct missing original bodies.

The runner's `Deployment::prepare_with_originals(source, interval, column)` binds
that column through source metadata and the query fingerprint. `OccurrenceDraft::display()`
and the optional match-envelope `display` field expose original objects or
references separately from complete contribution evidence. Decoding checks the
selected mode, Arrow schema, object JSON and local cap, with a 64 MiB display
budget and a one-million-entry ceiling; oversized results fail explicitly.
Full JSON bodies borrow verified result storage without reserializing their numbers.
Qualified scans use `prepare_qualified_scan_events_with_originals` for a separate
original column. A tagged carrier cannot also be selected as its original body.

SQL replay orders inputs by exact event time, textual event ID, propagation wave
and dispatch path. It does not claim parity with an arbitrary arrival order.
The production daemon's public clock remains whole-second; SQL retains up to six
fractional digits. Default/view root aggregates and existing `sliding_window`
output keep their previous contracts.

## Testing against ClickHouse

The engine tests run shared cases, correlation scenarios, targeted regressions
and the SigmaHQ differential in `clickhouse local`, with typed columns and a JSON
column. For the full suite, set `RSIGMA_SIGMA_CORPUS` to the workflow's pinned
SigmaHQ revision `994da16651194500b607a3007186c29779e1f961`. The targeted corpus-size
guard requires that checkout as well:

```bash
RSIGMA_CLICKHOUSE_LOCAL="clickhouse local" \
RSIGMA_SIGMA_CORPUS=/path/to/pinned/sigma \
  cargo test --locked --manifest-path local/upstream/rsigma/Cargo.toml -p rsigma-convert \
    --test clickhouse_regressions --test engine_clickhouse \
    -- --ignored --test-threads=1 --nocapture
```

`RSIGMA_CLICKHOUSE_LOCAL` is any command that reads `;`-terminated statements on stdin and prints TSV, such as `docker run -i --rm --entrypoint clickhouse altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf local`.

### Qualified state and scheduled sessions

The Rust backend exposes `state_fields` for the version 2 flat
[data contract](../rsigma-data/README.md). Each `FieldState` declares its UInt8
state column and permitted absent/null/array states. `validate_schema` verifies
metadata; generated predicates and distinct-count expressions guard row states.
These guards require the same disabled short-circuit setting as JSON text.
The option is a typed integration API, not an inferred storage convention.

The runner can set `session_history_start` when retaining a fixed scan origin.
Exact sessions then require an observed quiet gap after that boundary before
accepting session anchors. Scheduled queries publish only completed sessions;
see the [runner](../rsigma-antalya-runner/README.md#scheduled-sessions-and-filters).


## Numeric SQL specialization

The [optimization overview](optimizations.md) connects maintained rewrites to
their activation conditions, fallbacks and measured results.

Numeric predicates keep integer and floating literal intent through SQL rendering.
Native scalar comparisons avoid singleton array/lambda bindings. Homogeneous integer
equality lists use exact Int128 set membership when the physical source is integer;
floating tolerance and array `all`/`any` scopes remain unchanged. String, Dynamic and
JSON values retain the general coercion path.

Library callers can supply observed physical metadata through
`ClickHouseBackend::set_numeric_schema`. Source qualification in `rsigma-data` does
this for effective contract columns, rejecting conflicting prebound numeric
metadata with a typed error that retains its schema cause. Supported scalar
numeric fields then omit the general parser from SQL entirely. `validate_schema` rejects missing or changed
columns, and the generated predicate also throws on physical type drift when evaluated.
Preflight schema validation remains required, including for empty tables. Nullable
and LowCardinality wrappers remain part of that exact type check. Unsupported types
and arrays retain automatic dispatch; fields are never typed from their Sigma
literal alone. CLI/MCP conversion without source metadata keeps generic behavior.

`set_scalar_schema` similarly binds observed String, Bool and Int/UInt8–64
columns, including Nullable/LowCardinality wrappers. Qualification binds both
schemas and rejects conflicting prebound scalar metadata with a typed cause.
Text predicates, correlation keys and the default flat scalar field-reference
path then omit impossible floating-point formatting. Canonical typed field
references retain their separate Dynamic normalization. Float, JSON, arrays and explicit field-state profiles
retain their general normalization.

Direct single-field `value_count` checkpoints with sliding/tumbling windows
preserve native plain Int/UInt8–64 or Bool keys when scalar qualification proves
the domain. The selected distinct mode uses explicit `uniqCombined64(17)` (default)
or `uniqExact` (`distinct_mode=exact`), independently of the server's
`count_distinct_implementation` setting, and retains schema-drift refusals and
contribution evidence. Nullable/LowCardinality wrappers, floats, JSON, arrays,
optional/state-tagged fields, multi-field keys, sessions, per-trigger outputs and
chains keep canonical keys. Native-key specialization preserves distinct equality; estimation is a separate policy
(see [cardinality guarantees and confirmation](optimizations.md#distinct-cardinality-policy));
source preflight remains required even for empty inputs.

For qualified String columns, identity casts retain the original column in the
analyzed expression. Plain `contains` uses escaped `LIKE` on that column (or
`lowerUTF8(column)`), preserving substring semantics while allowing a compatible
text index to participate. This is not a token-search substitution: a word or
n-gram match alone does not establish an exact substring. An index on
`lowerUTF8(column)` must match that expression. Actual selection depends on the
engine, tokenizer and query; inspect `EXPLAIN indexes=1,actions=1` and read counters.
The converter does not create indexes or assume that one exists. Contains lists
and field-reference substrings retain their existing SQL paths.

Validated flat scalar integers also use bounded interval algebra: redundant bounds,
duplicate literals, impossible conjunctions and overlapping alternatives are
simplified before SQL rendering. Equality with a finite integral floating literal
whose absolute value is at most 2^52 also joins these sets: within that bound,
integer-to-Float64 conversion has a unique matching integer. Fractional, larger
and nonfinite literals retain the original floating path and tolerance. NULL remains a non-match. Identity casts preserve
the native column width and primary-key pruning; the schema guard's successful
branch folds during analysis. Small qualified numeric groups (up to eight distinct
literals) use direct comparisons while preserving floating equality tolerance.

Interval algebra is limited to 256 matcher nodes and 64 disjoint ranges; larger
expressions use the general converter. It does not combine constraints across
named condition blocks, arrays, JSON, floating domains or fields with explicit
field-state profiles. These cases remain supported through their existing conversion paths.
The optimizer never infers physical layout, creates indexes or persists
correlation state. See the [measured comparison](performance.md).

## Hot MergeTree design contract

The converter owns faithful predicates and correlation semantics; the source owner
owns table layout and ingestion. A qualified source supplies observed types before
conversion. Numeric and scalar qualification specialize supported predicates and
correlation keys; unsupported types retain their general normalization. The
benchmark's `ORDER BY id` table is a comparison fixture, not a recommended hot schema.

| Concern | Integration contract | Evidence required |
|---|---|---|
| Hot columns | Store frequently filtered fields in native typed columns; preserve original payload and missing/NULL state | Qualified metadata and exact rule results, including schema drift |
| Ordering | Choose leading keys from common selective source/tenant filters and event-time ranges; retain occurrence identity separately | `EXPLAIN indexes=1`, selected marks and read rows on representative distributions |
| Time filtering | Read the complete dependency history required by each correlation; the publication window alone is insufficient for chained or session rules | Boundary, late-event and retained-history fixtures |
| Early filtering | Keep key predicates visible to the optimizer; verify automatic PREWHERE before forcing it | Read bytes and plans; filtering must preserve deduplication semantics |
| Alternative access | Add projections, skipping indexes or inverted text indexes for demonstrated query patterns | Actual index selection, ingestion/storage overhead and query gain |
| Ingestion | Batch inserts and monitor active parts and merges | Insert latency, part counts and query latency with concurrent ingestion |
| Correlation state | Preserve exact windows, event identity, replay and expiry semantics | Full alert equivalence; aggregate-only witnesses are insufficient |

An incremental materialized view processes inserted blocks. It cannot replace a
general sliding/session/chain correlation without a state and replay contract.
Likewise, collapsing NULL or missing fields into default values to simplify a
schema changes Sigma behavior. These decisions belong to source qualification,
not silent SQL rewriting.

The hot audit separates query generation, physical pruning, part consolidation,
transport and engine execution. `OPTIMIZE FINAL` is a charged diagnostic on a
disposable table, not routine production maintenance. Memory-engine diagnostics
and Iceberg tests are separate profiles; neither establishes hot MergeTree parity.

These contracts follow ClickHouse guidance on
[ordering keys](https://clickhouse.com/docs/best-practices/choosing-a-primary-key),
[PREWHERE](https://clickhouse.com/docs/optimize/prewhere),
[insertion](https://clickhouse.com/docs/best-practices/selecting-an-insert-strategy)
and [materialized views](https://clickhouse.com/docs/best-practices/use-materialized-views).
