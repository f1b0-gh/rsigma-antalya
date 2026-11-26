# Physical access and data representation

## Expose predicates the engine can use

Inspect both the physical index expression and the executed predicate. Conversion,
normalization and error-checking wrappers can hide the original column. Verify
constant folding and actual selected marks; do not optimize by SQL text length.

For a qualified scalar String substring, an escaped `LIKE '%literal%'` on the
matching raw or `lowerUTF8` expression can expose a text ngram index where a
`position(...)` form does not on the tested engine. `%`, `_` and escape characters
must retain literal semantics. This is engine/profile dependent; it is not a rule
to rewrite every string predicate. Token membership is not arbitrary substring
matching. Consult the pinned engine and the
[text-index reference](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/textindexes).

Separate three facts: an index exists, the plan selects it, and it eliminates
useful work. Measure rare and broad matches, repeated and unique values, selected
parts/granules, read rows/bytes, preparation and storage. One surviving 8,192-row
granule for one hit can still amplify work. Smaller granules/compression blocks
need ingestion, storage and broad-scan controls; they are not a universal default.

For time/numeric filters, compare native typed predicates with wrappers and
check primary/min-max conditions. Preserve exact lower/upper bounds and clock
fallback semantics. A schema-known successful clock branch should be visible to
the optimizer without weakening invalid-type rejection. Moving a guard or bound
requires output and refusal controls, including negative times, precision and zones.
Moving a throwing check into the failure branch is not by itself proof of primary
key pruning: the tested DateTime64 wrapper still selected every mark. Use a raw
typed-column witness to isolate that cost; removing its guard is only admissible
when the surrounding schema-validation contract preserves required errors.
On the same pinned build, a schema-constant success branch with `CAST` to
`DateTime64(6, 'UTC')` folds for an already matching physical column, while the
`toDateTime64` wrapper does not. Verify selected granules on selective data and
retain drift refusals, lower-precision/timezone conversions and logical fallback.

Order keys, projections and PREWHERE follow actual tenant/source/time access and
payload selectivity. Keep occurrence identity as a separate contract. State whether
automatic PREWHERE/projection selection was enabled in the baseline; a disabled
control is not a comparison with engine defaults.

## Pay repeated transformations once when justified

Qualified native integers can avoid string allocation and string distinct state,
but only when homogeneous physical values preserve the application's canonical
equality. Mixed string/number sources or multi-field keys require separate proof.
Exact `uniqExact` semantics cannot be replaced by approximation for a speed claim.

Stored search views may avoid per-scan Unicode conversion. Bind the transformation
and version explicitly, retain original/case-sensitive fields and charge write and
storage costs. ASCII lowercase from another library is not Unicode case folding;
URL/path/decoded views are separate semantics, not implicit Sigma transformations.

Necessary-fragment candidate filters must over-approximate true matches, retain an
exact recheck and widen for unsupported/unindexed/overflow cases. Bounded extraction
must not lose a match late in a long value. Selective staging needs a dense fallback
and full acquisition/cleanup costs, not just a faster second query.

## Qualify Iceberg separately

Inspect manifest/file bounds, Parquet row-group statistics, partition transforms,
read bytes and object-store requests for the actual generated predicates. A hot
MergeTree text index does not imply equivalent lake pruning. Missing statistics or
coverage must retain candidates; unanchored substrings do not automatically benefit
from min/max bounds. See the [Iceberg metrics specification](https://iceberg.apache.org/spec/#field-level-metrics-and-statistics).

Keep the snapshot, schema/field bindings, deletes, source overlap/identity rules,
complete lookbacks and cache state explicit. A pinned snapshot establishes
reproducibility, not complete coverage. Evaluate hot, cold and combined-source paths
with identical logical output obligations before comparing latency.
