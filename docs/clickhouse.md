# ClickHouse / Antalya Backend

The `clickhouse` backend (aliases `ch` and `antalya`) converts Sigma detections
and correlations to ClickHouse SQL. Engine tests use Altinity Antalya
`26.6.8.20004.altinityantalya`. The [runner](runner.md)
handles source-bound execution. A host owns scheduling and alert publication.

After [preparing the CLI](upstream.md), run `rsigma backend convert --help`
for the complete command syntax.

```bash
rsigma backend convert rules/ -t clickhouse \
  -O database=ice -O table=security.windows \
  -O object_storage_cluster=swarm
```

This selects from ``ice.`security.windows` `` and appends
`SETTINGS precise_float_parsing = 1, object_storage_cluster = 'swarm'`.

Detection conditions support `N of` selectors by counting true selection
predicates, including under negation and other boolean expressions. This avoids
expanding every possible combination. The [execution matrix](qualification/sigma-execution.md)
checks these cases against explicit expected results.

## Backend options

Pass each option once via `-O key=value`. The CLI rejects unknown keys, duplicate keys and arguments without `=`. The Rust backend reports unknown keys through `validate_options()` and conversion.

| Option | Default | Effect |
|--------|---------|--------|
| `distinct_mode` | `exact` | `value_count` uses `uniqExact`. Set `hll` for hybrid `uniqCombined64(17)`. Event and temporal identity counts stay exact. Estimated dependencies propagate provenance; [exact confirmation](optimizations.md#distinct-cardinality-policy) requires full replay. |
| `table` | `security_events` | Events table. Quoted as one identifier, so an Iceberg table name such as `security.windows` stays whole. Overridden by pipeline `set_state` (`table`) and the per-rule `clickhouse.table` custom attribute. |
| `database` | unset | Database qualifying the table (`database.table`), typically a `DataLakeCatalog` database on Antalya. Overridden by pipeline state (`database`, or `schema`) and the `clickhouse.database` custom attribute. |
| `timestamp_field` | `timestamp` | `DateTime`/`DateTime64` column used by correlation windows. |
| `timestamp_fallback` | `evaluation` | With `rsigma.timestamp_field`: `skip`, `evaluation`, or `recorded:<physical column>`. |
| `timestamp_schema` | unset | JSON map of available flat field names to SQL types for logical timestamp extraction. Qualification supplies this metadata. |
| `as_of_unix_micros` | current query time | Signed 64-bit epoch microseconds fixing correlation evaluation time. Every correlation excludes later events. Required for reproducible scheduled or historical queries. |
| `event_id_field` | unset | Physical column holding stable logical event identity, including in JSON mode. Required for deterministic per-row counts when timestamps tie. |
| `correlation_evidence_limit` | unset | Include complete sorted `(detection, event_id, timestamp)` contributions in `__rsigma_contributions`. Requires `event_id_field` and a limit of 1 to 16,384. Missing/empty identities, duplicate detection/event pairs and excess contributions fail the query; they are never truncated. Detection names are limited to 256 bytes and event IDs to 1,024 bytes. Unsupported for per-event `sliding_window` event counts. |
| `correlation_event_field` | unset | Exact `String` column containing the original JSON for per-trigger event display. A non-tagged JSON-text payload can supply the original directly. See [per-trigger output](#per-trigger-correlation-output). |
| `json_field` | unset | Events live in this native `JSON` column; see [JSON mode](#json-mode). |
| `json_string_field` | unset | Events live in a validated `String` column containing JSON documents; supports [object scopes and positional paths](#json-text-and-object-scopes). Mutually exclusive with `json_field` and `array_fields`. |
| `tagged_json_schema` | unset | Version 3 tagged JSON decoder descriptor exported by `rsigma-data native-schema`. With this option, `json_string_field` names the physical column; SQL restores its logical document before applying predicates. See [tagged storage](data-contracts.md#version-3-tagged-native-json). |
| `tagged_json_storage` | `json` | Physical carrier for `tagged_json_schema`: `json` requires `JSON`, `text` requires `String` (including encoded Iceberg payloads). Both preserve the same logical contract. Tagged conversion requires `output_format_json_quote_64bit_integers=0`; conflicting overrides are rejected. |
| `array_fields` | unset | Comma-separated flat columns declared as scalar arrays, for example `tags,EventIDs`. The execution host must validate the source schema before dispatch. Incompatible with both JSON profiles. |
| `keyword_field` | unset | Column searched by keyword detections, such as a raw `message` column; see [Keywords](#keywords). |
| `object_storage_cluster` | unset | Antalya swarm cluster: appends `SETTINGS object_storage_cluster = '<name>'` so scans of Iceberg/Parquet data run on the swarm. |
| `settings` | unset | Extra query settings as comma-separated `name=value` pairs, for example `settings=use_iceberg_metadata_files_cache=1,max_threads=8`. Numbers and booleans are emitted bare, anything else quoted. Setting names must be identifiers. |
| `alert_table` | unset | Target table of the [`materialized_view`](#materialized_view) format (`TO <table>`). |
| `correlation_method` | unset | `sliding`, `tumbling`, or `session`, overriding each correlation rule's own `window`. |
| `gap` | unset | Default session gap (for example `5m`) when a session window is requested and the rule declares none. |
| `allow_approximate_session` | `false` | Explicitly permit session SQL that drops oversized sessions instead of splitting them. This approximation is unsuitable for publishing qualified alerts. |

Identifiers outside `[A-Za-z_][A-Za-z0-9_]*` are backtick-quoted and escaped.
`from_options` retains typed configuration errors. Call `validate_options`
before authorization. Conversion also checks the options.

Every query requires `precise_float_parsing=1`. A conflicting value produces
`ConfigurationError::ImpreciseFloatParsing`. The backend normalizes `true` to
`1` and includes the setting on materialized-view SELECTs. For transports
with separate settings, call `take_query_settings` for detections and
`take_correlation_query_settings` when the collection contains correlations.
Forward all returned settings on every execution.

Correlations default to `optimize_group_by_function_keys=0` and
`optimize_and_compare_chain=0` to avoid costly analyzer rewrites on the pinned
engine. Explicit backend settings override these defaults. The runner accepts
host overrides of implicit defaults and rejects conflicts with explicit
settings or required numeric semantics before authorization.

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

On the pinned engine `lowerUTF8` follows Rust lowercase, including contextual
sigma. Wildcards instead use regex simple case folding. It preserves one
scalar per scalar, including for `?` and newline. Wildcard strings have no
`re` pattern-size limit. Negation wraps nullable comparisons in
`NOT ifNull(expr, false)` so a missing field satisfies a negated filter.

Canonical numeric text follows Rust Display, including exact UInt64 values,
scientific expansion, decimal ties, negative zero and `NaN`. Comparisons use
the stored Float32/Float64 bits directly. Integer and floating rule literals
take separate paths. Signed overflow and underflow parse as infinity and signed
zero. NaN satisfies no numeric comparison. Float equality uses absolute
`f64::EPSILON`, so infinity fails equality with itself. These rules also apply
inside scalar arrays and JSON-text scopes. Storage promotion or LowCardinality
deduplication can discard precision or a zero sign before conversion.

Numeric lists share conversions within each literal type. `AnyOf` accepts one
match. `AllOf` can match different array members. Negation applies to the whole
item. Contains lists share the scalar formatter across 255-needle chunks.
String alternatives with at least nine leaves share canonical text for exact,
prefix, suffix and wildcard predicates, including nested `windash` alternatives.
See [schema specialization](#numeric-sql-specialization) and the
[measurement scope](optimizations.md#what-the-measurements-establish).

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

Untagged native JSON evaluates scalars and mixed scalar arrays dynamically.
A nested array fails the runtime guard even if an earlier member matched.
Validate row shapes before dispatch. Storage promotion in mixed numeric arrays
can lose precision before the query reads the data.

Qualified native array `fieldref` compares length, order, scalar member types
and null members. State columns distinguish missing, null and empty arrays.
Raw native array references refuse conversion. Native JSON container references
fail a runtime guard. JSON text supports exact references between arrays,
objects and nested arrays, including scoped or indexed left operands and a
right operand resolved at the root. Structured equality compares nested types,
case and array order. Object key order is immaterial. Missing operands never
match and explicit null equals explicit null.

Structured comparisons preserve string and numeric tokens. They admit at most
ten descendant levels and 65,536 paired nodes, and enforce document and array
limits. Duplicate keys, budget excess and invalid input fail the query.
For substring, prefix and suffix references, the left operand can supply a
matching scalar array member, recursively in JSON text. The right operand must
be a scalar. Object properties are searched only through selected paths.

### Regex compatibility

The backend uses the evaluator's pinned Rust regex parser for Unicode classes,
case folding, flags, dot/newline and multiline behavior. RE2 executes compatible
expressions, including ASCII boundaries. Counts and nested repeat products
above RE2's 1000 limit are decomposed into equivalent pieces. Look-around
and backreferences fail at parsing. [Sigma regex modifiers](https://sigmahq.io/sigma-specification/specification/sigma-appendix-modifiers.html)

Unicode, directional, half-word and CRLF assertions use a bounded SQL automaton
with the parser's Unicode word table. Captures, alternatives, nullable loops
and repeated assertions preserve Boolean matching.

| Resource | Limit |
|---|---|
| Pattern input and translated SQL pattern | 128 KiB each, with at most 64 Unicode/Perl class atoms before translation |
| Assertion graph | 4096 states, 16,384 edges and guarded routes, 65,536 epsilon-closure steps |
| Runtime assertion input | Valid UTF-8, up to 1 MiB per value |
| Runtime assertion work | `(character positions including EOF) × (guarded routes + character classes + 1) ≤ 8,388,608` |

Capacity errors refuse conversion or fail execution before returning a partial
match. Server memory, time and query-size limits apply independently.

### NULL and absent fields

With raw flat columns, a non-nullable String can store an absent value as
`''`, matching an empty-string rule. Nullable columns can store SQL NULL,
but alone cannot encode both missing and explicit null. Untagged native JSON
also collapses that distinction. JSON text, tagged JSON and qualified flat
state columns preserve it. [Presence encodings](data-contracts.md#flat-storage-and-fidelity)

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
expressed in SQL. Keyword token tagging
preserves the integer spelling `-0` and oversized integer tokens parsed as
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
A path through arrays collects terminal values in encounter order. Inside a
scope it selects the first hit. Implicit traversal admits up to 64 steps and
65,536 visited nodes and refuses excess work. Field references inside scopes compare the selected member's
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
predicates. See [data contracts](data-contracts.md) for ingestion, shape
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

For repeated full-table counts on a low-cardinality hot column `E`, a MergeTree
projection can store the frequency of each raw value. Add it once and
materialize it for existing parts.

```sql
ALTER TABLE events ADD PROJECTION counts_by_e (SELECT E, count() GROUP BY E);
ALTER TABLE events MATERIALIZE PROJECTION counts_by_e SETTINGS mutations_sync = 2;
```

Pass `-p tests/performance/detection-count-by-e.yml` when converting a scalar
count whose entire predicate depends on `E`. The pipeline sums the frequencies
for values matching the generated Sigma predicate. This preserves the original
case handling. Enable `optimize_use_projections` and check `projections` and
`read_rows` in `system.query_log`. Counts scoped by tenant, site, time or other
columns need those dimensions in the grouping or the ordinary scoped query.
[Hosted comparison](performance.md#hosted-substring-and-regex-comparison)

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

The bearer-server fixture installs a revised view in a separate writable
database, backfills a disjoint pre-cutover interval and retires the old view.
The host coordinates concurrent inserts, prior alerts and revision provenance.
A stored hit still needs durable publication.

### `sliding_window`

This format emits per-row trailing counts for sliding `event_count` correlations.
See [correlations](#correlations) for its fields and tie handling.

### `correlation_events`

Use this format for every satisfied root evaluation, including transient
matches, with optional original contributions and event display.
[Per-trigger correlation output](#per-trigger-correlation-output)

## Correlations

With `as_of_unix_micros`, the physical correlation clock accepts non-nullable
`DateTime` or `DateTime64` up to precision six. With `as_of_unix_nanos` the
event clock requires non-nullable `DateTime64(9)` and the cutoff, windows and
contribution timestamps use signed nanoseconds. Both clocks support pre-epoch
instants. Configure one evaluation unit per query. The host checks metadata
with `validate_correlation_timestamp` and the query guards against type drift.

`rsigma.timestamp_field` selects a logical event clock evaluated in whole seconds in both profiles. Process string
declarations in collection order (detections, then correlations), prepending
each new name to `@timestamp`, `timestamp`, `EventTime`, `TimeCreated`,
`eventTime`. Repeated names retain their position. Unreferenced declarations
participate. Non-string declarations have no effect.

- The first parseable value wins. Integers/floats use epoch seconds, or
  milliseconds when the absolute value exceeds 10^12. Floor fractional seconds,
  including negative values. Strings use the evaluator's RFC3339/naive UTC
  syntax, calendar range and leap-second rules. Numeric strings, containers,
  booleans, null and missing values fall through.
- Limit timestamp strings to 1 MiB and the priority list to 64 distinct names
  of 256 bytes. Flat profiles require `timestamp_schema`. The exact literal key,
  including explicit null, takes precedence over navigation. Signed and escaped
  array indices allow 31 indices after the root and 4096 members per array.
  A dotted flat key supplies no nested object prefix. Optional nullable/array
  literal keys that can mask a path require presence metadata. Malformed escaped
  paths also require root presence. Native date leaves must have microsecond
  or coarser precision. Untagged native JSON refuses logical clocks.
- `timestamp_fallback=skip` excludes the event from updates. `evaluation` uses
  the fixed cutoff, floored to seconds, or query-stable time if omitted.
  `recorded:<column>` replays retained processing time from a compatible
  non-nullable physical timestamp. A chosen fallback outside the evaluator's
  calendar fails. Logical event clocks have whole-second precision.

The eight correlation kinds are `event_count`, `value_count`, `value_sum`,
`value_avg`, `value_median`, `value_percentile`, `temporal` and
`temporal_ordered`. All operate on detections declared in the collection.

| Method | Query shape |
|--------|-------------|
| `sliding` (default) | aggregate over the inclusive interval `[as_of - timespan, as_of]`, grouped by `group-by`. With `-f sliding_window`, `event_count` uses ordered prefix counts and a strict ASOF history lookup to count each row's inclusive trailing window. |
| `tumbling` | UTC epoch-aligned buckets computed in signed microseconds. `correlation_bucket` is the bucket start as an Int64 epoch-microsecond value, including before 1970. |
| `session` | Exact greedy splitting when the gap from the previous hit or span from the session start exceeds its limit. Equality stays in the session. Returns one final aggregate per qualifying session. `allow_approximate_session=true` retains the explicitly warned approximation that drops oversized sessions. |

All methods exclude events after `as_of_unix_micros` or query-stable
`now64(6, 'UTC')` when omitted. Tumbling and session queries read source
history through that cutoff. Stable replay also requires an immutable source
snapshot and complete dependency lookback. The host's checkpoint traversal
interval must preserve the inclusive lower bound of trailing windows.

**Sessions.** A group admits at most 4096 distinct timestamps in its full
queried history. It must include preceding session history to preserve the
span anchor. With a ten-second gap and span, hits at 0, 6 and 12 form sessions
of two and one. A checkpoint returns final aggregates, including historical
sessions. `session_id` is the one-based ordinal within the group and selected
history. Filter it or `last_seen` to select one session.

**Numeric input.** Sum, average, median and percentile each require one value
field. Decimal strings include signed underflow/overflow and case-insensitive
`NaN`, `Inf` and `Infinity`. Missing, null, boolean, invalid-string and
container values are excluded from the accumulator. Group-valid hits still
trigger evaluation and can contribute evidence. In sessions only retained
values establish or advance anchors. An excluded hit can reset expired state
but cannot bridge a gap. Empty count/sum/average epochs have zero values
(negative zero for sum) and NULL anchors. Median/percentile return no result
without finite values. Scheduled publication excludes unanchored epochs.
An empty source emits no alert.

**Numeric ordering.** Sum and average replay by timestamp then textual event
ID. Conflicting values at one timestamp/ID require at most two numeric inputs,
or a common finite binary scale proving all partial sums exact and finite.
Equal tied values are supported. Supply a stable `event_id_field` to disambiguate
other simultaneous values. Exact numeric sessions cap all hits at 16,384 per
session, including excluded inputs. Sliding and tumbling windows have no
session hit cap. Nonfinite numeric inputs establish session anchors. Percentiles
discard nonfinite values, preserve signed-zero ordering, default to rank 50 and
clamp ranks above 100. Sum/average retain nonfinite values. An infinite result
can satisfy a threshold. NaN satisfies none, including `neq`. Numeric equality
uses absolute `f64::EPSILON`. Arrow retains nonfinite Float64 results and the
runner emits JSON strings `"Infinity"`, `"-Infinity"` or `"NaN"`.

**Distinct keys.** Multi-field `value_count` uses byte-length-prefixed scalar
components. A missing or container component excludes the tuple. Explicit null
and the literal string `"null"` share a key. JSON text and qualified state
columns preserve presence. For flat fields that allow both missing and null,
qualification requires state metadata. Raw flat conversion treats NULL as present
null. Untagged native JSON requires non-null scalars. Computation uses the
selected [distinct policy](optimizations.md#distinct-cardinality-policy).

**Temporal conditions.** An incomplete ordered sequence has value zero for
thresholds such as `eq: 0`, while Boolean conditions require a complete
ordering. Session gaps outside signed 64-bit seconds are refused. Approximate
sessions are excluded from qualification.

`temporal_ordered` checks the order with one `min(if(rule_name = ..., timestamp, NULL)) OVER (PARTITION BY ...)` step per referenced rule.

Detection `fields:` projections affect displayed results only. Internal correlation sources project a common column order: timestamp, scalar grouping keys, scalar aggregate values and detection identity. Group aliases resolve against the detection ID and name before the UNION, so sources may have different column orders and unrelated fields. Missing, null and container group keys are excluded. Native arrays still resolve their physical columns and validate state metadata before exclusion.

Two distinct detections matching one event contribute two hits, as in the evaluator. Referencing one detection by both ID and name contributes only one hit. Ambiguous detection references are rejected. Group labels must be unique and must not collide with generated output names (`rule_name`, aggregate labels, window/session labels, `first_seen`, `last_seen`) or the internal `__rsigma_` / `__step_` prefixes; conflicting labels return `CorrelationError::ConflictingGroupLabel`. Use a group alias to rename a conflicting source field. This does not deduplicate hot/cold copies of a logical event; the execution source must handle that before correlations.

The experimental `sliding_window` result contains the group labels,
`correlation_timestamp`, `correlation_event_id`, `rule_name` and
`correlation_event_count`. Hydrate source payloads separately when required. Counts replay events in canonical order:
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

Use collection conversion or qualified preparation for all eight kinds of
child and parent correlation. Every dependency must resolve by ID or name.
Each child reevaluates on input hits in event-time and textual-ID order. A
match emits the triggering timestamp and ID. Within one event, replay preserves
detector declaration order and child dispatch order, including transient
conditions. Each fired child propagates once per emitted group, event and wave.

A parent can read child group fields, the typed child metric (the correlation
type or `sigma_metric`, including mapped aliases) and retained original fields.
Group fields take precedence over a colliding metric. Original fields in one
composite key must come from the same original event. Missing or container
keys exclude that projection. Distinct child groups projecting into one
parent group each contribute. Repeated names/IDs resolving to the same child
identify one occurrence. A temporal selector counts distinct resolved rules.

| Requirement | Bound or behavior |
|---|---|
| History and clocks | Fixed `as_of_unix_micros`, stable `event_id_field` and complete prior history. Future rows are excluded before validation. |
| Identity | Unique detection/event pairs, nonempty IDs up to 1024 bytes, one signed timestamp in the query clock unit per event ID within its group. Conflicting clocks, identities or projected payloads fail the scan. |
| Group inputs | At most 4096 hits per intermediate input group or directly referenced root detection group. |
| Graph | At most ten correlation levels including the root and 64 intermediate nodes per root. Cycles, ambiguous references and conflicting aliases are refused. |
| Windows | Sliding, tumbling or exact session at each node. `correlation_method` overrides every node. Approximate sessions and replay-collection `clickhouse.*` overrides are refused. |
| Output | `default` and `view` return checkpoint aggregates. Use `correlation_events` for each satisfied root evaluation and active root runtime controls. |

With `correlation_evidence_limit`, the root returns the canonical original
detection contributions through all levels. Shared child paths do not duplicate
an original contribution. The default temporal condition requires all resolved
child identities. An explicit numeric threshold keeps its stated value.
Incompatible dependencies prevent qualified preparation of their parents.

Complex chains may exceed parser limits. The functional matrix permits 2 MiB
of SQL and 250,000 AST nodes, 700 MB query memory and a 45-second process
deadline. The runner independently admits at most 1 MiB per prepared query.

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

Run the ignored converter engine suites after preparing upstream. Supply a local
SigmaHQ checkout at revision `994da16651194500b607a3007186c29779e1f961` for
the grouping differential and the targeted corpus-size guard.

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
[data contract](data-contracts.md). Each `FieldState` declares its UInt8
state column and permitted absent/null/array states. `validate_schema` verifies
metadata; generated predicates and distinct-count expressions guard row states.
These guards require the same disabled short-circuit setting as JSON text.
The option is a typed integration API, not an inferred storage convention.

The runner can set `session_history_start` when retaining a fixed scan origin.
Exact sessions then require an observed quiet gap after that boundary before
accepting session anchors. Scheduled queries publish only completed sessions;
see the [runner](runner.md#scheduled-sessions-and-filters).


## Numeric SQL specialization

When the observed field is an integer, homogeneous integer equality lists can
use Int128 set membership. String, Dynamic and JSON values use general coercion.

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
the domain. The selected distinct mode uses explicit `uniqExact` (default)
or `uniqCombined64(17)` (`distinct_mode=hll`), independently of the server's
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

Incremental MVs process inserted blocks. Sliding, session and chain queries
need cross-block history. Measure layout changes on the target storage engine,
including ingestion and merge costs. Charge `OPTIMIZE FINAL` separately when
used for a disposable compaction diagnostic.

These contracts follow ClickHouse guidance on
[ordering keys](https://clickhouse.com/docs/best-practices/choosing-a-primary-key),
[PREWHERE](https://clickhouse.com/docs/optimize/prewhere),
[insertion](https://clickhouse.com/docs/best-practices/selecting-an-insert-strategy)
and [materialized views](https://clickhouse.com/docs/best-practices/use-materialized-views).
