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
| Compiled window cutoff | Incorrect saturating arithmetic on the pinned engine's JIT path | Conditional saturation preserves inclusive bounds with expression compilation enabled. This is a correctness prerequisite, not a reason to disable compilation globally. |
| Direct sliding event counts | Repeated replay-array growth and copying | Prefix counts plus strict ASOF subtraction for direct stateless `event_count`, without evidence/display/retention controls. Input caps, timestamp ties and occurrence identity remain checked. Chained/stateful/evidence outputs retain replay. |
| Native exact distinct keys | Integer-to-string conversion and string hashing | Direct single-field `value_count`, sliding or tumbling checkpoint output, observed plain Int/UInt8–64 or Bool. Uses `uniqExact`; fixed output types and explicit drift refusal protect UNION inputs. Nullable/wrapped, floating, JSON, optional/state-tagged, multi-field, session and per-trigger/chained profiles retain canonical keys. Direct contribution evidence remains available. |

Detailed contracts, public metadata APIs and option names are in the
[backend reference](clickhouse.md#numeric-sql-specialization). Hosts must forward
the generated settings on every execution. CLI/MCP conversion without observed
metadata uses generic SQL; deploying a typed table alone does not activate a
metadata-dependent specialization.

## What the measurements establish

The [performance report](performance.md) records engine versions, resource
envelopes, result admission, timing boundaries and measured gains. It separates
client wall time from server counters and complete findings from count-only
queries. Improvements from different cohorts must not be added together.

The 133-pattern string probe reduces SQL from 315,534 bytes to below 32 KiB;
tracked server query memory falls from about 160 MB to 8.4 MB in native mode
and 266 MB to 21 MB in JSON mode. Converter RSS and SQL-size controls are
reported separately in the [backend reference](clickhouse.md#modifier-mapping);
small rules show no demonstrated RSS/throughput gain. A 20,000-needle contains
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

## Deployment choices and experimental boundaries

Physical ordering, PREWHERE, projections, stored normalization, shared scans and
incremental buckets have isolated profiles in the
[experimental laboratory](../experimental/sql-performance/README.md). They are
not automatic converter optimizations. General incremental state still needs
replay, expiration and late-event semantics; the append-count prototype double
counts replayed occurrences. The converter does not install layouts or indexes.

The measured low-memory allocator policy is also a deployment diagnostic, not an
allocator override shipped by this project. Increasing the service envelope
changes the memory tradeoff and requires independent capacity qualification.

Elasticsearch's [`COUNT_DISTINCT`](https://www.elastic.co/docs/reference/query-languages/esql/functions-operators/aggregation-functions/count_distinct)
uses HyperLogLog++. Matching a small fixture does not give it a universal exact
cardinality guarantee. Exact and approximate routes must be identified separately
in comparisons; HLL is not activated by the native-key optimization above.

Raw SQL, plans, samples, rejected candidates and execution history belong in
ignored `local/`; maintained documentation describes the current implementation
and its admitted evidence.
