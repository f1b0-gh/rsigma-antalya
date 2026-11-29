# SQL optimizations

The converter specializes SQL using observed source metadata and the requested
correlation output. Qualification is an execution contract: the host validates
the schema before dispatch, including empty inputs; generated guards also reject
type drift when evaluated. Unsupported specialization profiles retain the general
converter. Sigma literals alone do not establish physical column types.

## Maintained paths

| Optimization | Cost removed | Activation and semantic boundary |
|---|---|---|
| Native numeric predicates | Generic text parsing and singleton lambda bindings | Observed numeric schema; integer set membership remains exact, floating comparisons keep their tolerance. Arrays and unqualified JSON/Dynamic values retain general dispatch. |
| Shared numeric lists | Repeated numeric parsers for each literal | Compatible `AnyOf`/`AllOf` terms share conversion; integer and floating lists stay separate to protect large integers. Mixed predicates and quantifier boundaries remain intact. |
| Shared scalar string alternatives | Repeated canonical formatting and cloned matcher trees | At least nine exact/prefix/suffix/wildcard leaves, including nested `windash` alternatives. The compiler borrows the IR with a depth-bounded iterator stack; small lists and `all` retain their prior paths because terms can match different array elements. |
| Bounded integer interval algebra | Repeated bounds, duplicate literals and impossible alternatives | Qualified scalar integers, at most 256 nodes and 64 disjoint ranges. No rewriting across named condition blocks or array scopes; larger/fractional/nonfinite domains retain their original comparison path. |
| Qualified scalar text | Impossible floating-point normalization | Observed String, Bool and Int/UInt8–64, with exact wrapper checks. Canonical field-reference, JSON, floating and explicit field-state semantics keep their separate normalization. |
| Index-visible substring predicate | String wrappers that obscure the indexed expression | Qualified flat String `contains` uses escaped `LIKE` and a removable identity cast. Unicode case behavior and literal `%`, `_`, backslash are preserved. The converter creates no index; selection requires a matching physical text index. Lists and field-reference substrings retain their own paths. |
| Batched substring lists | Repeated scalar conversion/lowercasing | `multiSearchAny` batches up to 255 needles; larger lists share normalized text across chunks. Wildcard lists use the evaluator's Unicode simple-fold mapping, not ASCII normalization. |
| Correlation analyzer defaults | Expensive rewrites of nested expression graphs | `optimize_group_by_function_keys=0` and `optimize_and_compare_chain=0` on correlations; explicit supported overrides remain possible. Required semantic settings are still enforced. |
| Visible timestamp column | Conversion wrappers that prevent key pruning | The identity cast folds for matching non-null microsecond UTC timestamps. Other admitted timestamp precisions/time zones retain conversion. The table's ordering determines whether pruning helps. |
| Native source-window bounds | Parquet row-group decoding outside the retained window | Flat or mapped native timestamps in runner source scans use typed microsecond constants. Snapshot, tenant, canonical duplicate checks and signed inclusive bounds are retained. Explicit logical clocks and derived ECSpect projections keep their separate validation paths. Actual pruning requires usable statistics and engine support. |
| Bounded exact source identity | Separate selected-row and unbounded distinct states | Flat discrete canonical scalars use one `groupUniqArray(2)` state. Every canonical field participates before rule filtering; floats/NaN, arrays, documents and projections retain the general exact path. |
| Query-bounded external aggregation | Memory refusals before the engine-relative spill threshold | Prepared runner scans set a 256 MiB absolute threshold under their 512 MiB query cap. Lower relative thresholds remain effective; merge/output and concurrent process memory still require capacity checks. |
| Compiled window cutoff | Incorrect saturating arithmetic on the pinned engine's JIT path | Conditional saturation preserves inclusive bounds with expression compilation enabled. This is a correctness prerequisite, not a reason to disable compilation globally. |
| Direct sliding event counts | Repeated replay-array growth and copying | Prefix counts plus strict ASOF subtraction for direct stateless `event_count`, without evidence/display/retention controls. Input caps, timestamp ties and occurrence identity remain checked. Chained/stateful/evidence outputs retain replay. |
| Native distinct keys | Integer-to-string conversion and string hashing | Direct single-field `value_count`, sliding or tumbling checkpoint output, observed plain Int/UInt8–64 or Bool. Uses the selected distinct mode; fixed output types and explicit drift refusal protect UNION inputs. Nullable/wrapped, floating, JSON, optional/state-tagged, multi-field, session and per-trigger/chained profiles retain canonical keys. Direct contribution evidence remains available. |

Detailed contracts, public metadata APIs and option names are in the
[backend reference](clickhouse.md#numeric-sql-specialization). Hosts must forward
the generated settings on every execution. CLI/MCP conversion without observed
metadata uses generic SQL; deploying a typed table alone does not activate a
metadata-dependent specialization.

Complete-evidence encoding also coalesces staging/hash writes in an 8 KiB buffer,
retaining identical canonical bytes and typed errors. See [full-runner qualification](../iceberg-optim.md#full-runner-costs-and-bounded-aggregation).

## Distinct cardinality policy

**Approx** (`distinct_mode=hll`) is the default for `value_count`: ClickHouse
[`uniqCombined64(17)`](https://clickhouse.com/docs/reference/functions/aggregate-functions/uniqCombined64)
combines a small array, a hash table and HyperLogLog with 64-bit hashes. It uses
bounded sketch storage at high cardinality. `distinct_mode=exact` selects
`uniqExact`. Ordinary event counts and temporal rule-identity counts stay exact.
Both modes preserve the same key normalization, NULL handling, windows and input
limits. Per-event and chained replay reduce the current queue using the selected
algorithm; this is not an incremental sketch and does not remove replay costs.

Estimated outputs carry `DISTINCT_ESTIMATE_WARNING`, including parents of estimated
children. The runner accepts that diagnostic specifically and binds the actual
mode to the approved request and run descriptor. Other warnings remain refusals.
Small-set equality does not constitute an exact guarantee: hashing and estimation
can change threshold decisions in either direction, including reset/suppression
and downstream trajectories. There is no universal error bound or recall promise.
Pin the engine, schema and query for reproducible estimates: native integer and
canonical string keys preserve exact equality but need not produce identical HLL
estimates. A change of storage representation requires qualification.

Use exact mode for a strict Sigma cardinality oracle. To confirm an estimated run,
replay the **entire retained source, time window and dependency graph** in exact
mode, with fresh authorization and a separate logical invocation. Rechecking only
estimated positives misses possible false negatives. A manifest does not freeze a
mutable hot table: the host must retain the original source. The runner's
`Deployment::prepare_exact_confirmation` checks that retained context. Old deployment
bundles restore exact mode; new bundles bind the selected mode to their revision.

A bounded hot MergeTree probe (one million rows, 2 CPUs, 4 GiB service, two warmups
and five rotating samples per route) compared `uniqExact`, `uniqCombined64(17)`,
`uniq` and `uniqHLL12` on identical generated keys and buckets:

| Cardinality profile | Exact median | Combined64 median | Largest observed relative error |
|---|---:|---:|---:|
| Repeated small sets | 123 ms | 114 ms | 0% |
| Four groups of 2,500 values | 125 ms | 136 ms | 0% |
| One group of 1,000,000 unique values | 241 ms | 163 ms | 0.1148% |

At one million unique values, tracked query memory fell from 48.55 MB to 4.26 MB;
server user CPU fell from 317 to 253 ms. `uniq` took 191 ms with 0.1943% error;
`uniqHLL12` took 168 ms but reached 6.32% error on the intermediate profile.
These observations motivate the hybrid choice, not a universal speedup or error
bound. This is a hot aggregate measurement, not Iceberg, end-to-end runner
throughput or a new Elasticsearch comparison. The maintained pySigma comparison
and differential matrix explicitly request exact mode.

## What the measurements establish

The [performance report](performance.md) records engine versions, resource
envelopes, result admission, timing boundaries and measured gains. It separates
client wall time from server counters and complete findings from count-only
queries. Improvements from different cohorts must not be added together.

The 133-pattern string probe reduces SQL from 315,534 bytes to below 32 KiB;
tracked server query memory falls from about 160 MB to 8.4 MB in native mode
and 266 MB to 21 MB in JSON mode. A separate release-build probe retaining
64 generated outputs measured converter peak RSS at 25,268–25,392 →
5,424–5,488 KiB for native input and 43,216–43,252 → 5,696–5,760 KiB for JSON.
The large server queries use identical raised parser/AST ceilings; the default
query-size gate is separate. Small rules show no demonstrated RSS/throughput
gain. A 20,000-needle contains
probe reduces SQL from 381,609 to 207,531 bytes through cross-chunk sharing.

Selective timestamp probes read 8,192 or 16,960 rows instead of one million;
the broad scan does not improve substantially. Dense direct sliding-count probes
improve 12.6–14.4× and reduce query memory from about 159 MB to 8 MB. Those probes
exclude evidence, which the runner requires for publishable correlations.
Text indexes substantially help rare substrings in the admitted fixture, with
little or no gain for common matches. No independent speedup is claimed for a
rewrite without an isolated measurement.

These performance results concern **hot MergeTree**. Logical equivalence on
Iceberg does not prove file pruning, predicate pushdown or comparable latency.
The current generated-SQL Iceberg pruning and end-to-end runner throughput are
not qualified by these hot measurements.

## Shadow-column pruning

A retained synthetic check uses the historical sudoers predicate with a physical
`linux.file.idx` column and an `ngrambf_v1` skipping index on hot MergeTree:

```sql
`linux.file.idx` String MATERIALIZED lower(ifNull(`linux.file`, '')),
INDEX idx_file_shadow `linux.file.idx` TYPE ngrambf_v1(4, 4096, 3, 0) GRANULARITY 4
```

The fixture retains the historical amplifier's string layouts and sort keys;
it does not reproduce the original document's timestamp partitioning. The
candidate replaces the file predicate's `ILIKE` with `LIKE` on that column.
The command-line alternative and exclusions remain unchanged. This experiment
qualifies fixed, nonempty ASCII patterns; it does not establish a general Unicode
case-folding rewrite. Ten separate controls cover uppercase ASCII, Unicode path
content, null and empty files, the exact command-line alternative and exclusions.
The large-volume index is populated during insertion; its post-load
materialization cost is outside that check.

The 101-event, one-million-event and 50-million-event checks preserve every
baseline decision on typed, native JSON and hybrid layouts, including null and
empty-value cases. The typed and hybrid shadow variants also preserve every
full-rule decision: 10,396,050 matches at 50 million rows. The common prefix
returns 31,188,121 matches and retains all granules; the full rule also reads
all rows. The rare `%_#180214` pattern returns 84 matches: both shadow variants
read 65,536 rows instead of 50 million. Each retains eight granules, out of
6,115 for typed and 6,116 for hybrid. The one-million-row suffix probe has zero
matches; it is an absence control, not a rare positive witness.

The original document's typed and hybrid DDL is refused by Antalya
26.6.8.20004 because `idx_file` indexes `Nullable(String)`. Remove that invalid
index from the initial DDL; keep the nullable source column. A separate 101-row
check retains the original date, numeric and LowCardinality types, sort keys,
monthly partitions, command index and text aliases. After loading, it adds the
shadow column and index, runs `MATERIALIZE COLUMN` and `MATERIALIZE INDEX`, and
checks all four mutations completed. All three layouts retain the 101 identities,
17 null files, one empty outcome and the same 21 matching identities. The shadow
index has physical bytes and appears in each typed layout's plan. This finite
check does not establish large-volume backfill cost or pruning.

The corrected original typed schema also passes at 50 million rows. Full identity,
field, null/empty and rule-decision checks pass before and after both materialization
mutations. The shadow column is physically stored for every row. The rare suffix
still returns 84 matches and reads 65,212 rows; the common prefix and complete rule
still read all 50 million. Initial insertion leaves 1,526 parts; ordinary merges
run during materialization and leave one part. Mutation clocks and storage changes
therefore include compaction and do not isolate index-building cost. The fixture
uses one date and one category, so it establishes no partition pruning or benefit
from a selective category predicate. Original hybrid backfill remains unqualified.

These are correctness and physical-read observations, not admitted latency
measurements. The large string-layout run uses explicitly unmerged parts. The original 50-iteration comparison
remains open. Source SQL, complete plans and receipts are retained locally; this
experiment is separate from the maintained converter and installs no production
schema changes.

## Deployment choices and experimental boundaries

Physical ordering, PREWHERE, projections, stored normalization and
incremental buckets have isolated profiles in the
[experimental laboratory](../experimental/sql-performance/README.md). They are
not automatic converter optimizations. General incremental state still needs
replay, expiration and late-event semantics; the append-count prototype double
counts replayed occurrences. The converter does not install layouts or indexes.

The runner's [catalogue planner](runner-consumer.md#automatically-plan-correlation-scans)
automatically shares compatible fixed-window count/exact-distinct/approximate-distinct
scans, preserving canonical input checks, per-member thresholds, identities and
complete contribution evidence. Other profiles keep individual execution. The
[full-runner qualification](performance.md#automatic-correlation-scans-with-complete-evidence)
measures the maintained path on hot and Iceberg catalogue sources. The separate
aggregate-only converter bridge remains a laboratory tool.

The measured low-memory allocator policy is also a deployment diagnostic, not an
allocator override shipped by this project. Increasing the service envelope
changes the memory tradeoff and requires independent capacity qualification.

Elasticsearch's [`COUNT_DISTINCT`](https://www.elastic.co/docs/reference/query-languages/esql/functions-operators/aggregation-functions/count_distinct)
uses HyperLogLog++. Matching a small fixture does not give it a universal exact
cardinality guarantee. Exact and approximate routes must be identified separately
in comparisons; native-key specialization and estimator choice are independent.

Raw SQL, plans, samples, rejected candidates and execution history belong in
ignored `local/`; maintained documentation describes the current implementation
and its admitted evidence.
