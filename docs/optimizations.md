# SQL optimizations

The converter uses the observed schema and requested output to choose a query
plan. The host validates the schema before dispatch, including for empty inputs,
and forwards the generated settings. Without observed metadata the CLI and MCP
use the generic conversion. [Backend options and qualification](clickhouse.md#numeric-sql-specialization)

## Maintained paths

| Path | Eligibility and effect |
|---|---|
| Numeric predicates | A qualified scalar numeric type avoids text parsing. Compatible list alternatives share conversion. Integers keep exact membership and remain separate from floating comparisons and their tolerance. |
| Integer ranges | Within one condition and array scope, at most 256 nodes and 64 disjoint ranges can be combined. Fractional, nonfinite and larger domains use ordinary comparisons. |
| String alternatives | Nine or more eligible exact/prefix/suffix/wildcard leaves share conversion, including nested `windash`. An `all` list retains element semantics. `multiSearchAny` batches up to 255 needles and shares normalized text across chunks. |
| Flat scalar text | Observed String, Bool and Int/UInt8–64 take a simpler conversion. Field references and explicit state checks retain their own normalization. A scalar String `contains` emits escaped `LIKE` and can use a matching text index. Unicode, literal percent, underscore and backslash retain their meanings. |
| Time bounds | A matching non-null `DateTime64(6, 'UTC')` cast folds to the physical column. Flat/mapped native runner clocks use signed inclusive microsecond bounds. Logical clocks and ECSpect projections have separate validation. |
| Direct sliding event count | Prefix counts and strict ASOF subtraction apply to direct stateless results without evidence, display, retention or active runtime controls. Input limits, timestamp ties and identity checks still apply. Chained and publishable evidence outputs use replay. |
| Native distinct keys | Direct single-field `value_count` over plain Bool or Int/UInt8–64 can aggregate native keys for eligible sliding or tumbling checkpoint outputs. Wrapped, floating, optional/state-tagged, multi-field, session and per-trigger/chained profiles use canonical keys. |
| Correlation settings | Correlations default to `optimize_group_by_function_keys=0` and `optimize_and_compare_chain=0`. Conditional saturation preserves inclusive cutoff arithmetic with expression compilation enabled on the pinned engine. |

For runner scans, flat discrete scalars normally use a bounded exact state for
conflicting event IDs. Eligible protected direct Iceberg snapshots can reuse
a separate, verified identity proof. Compatible fixed-window correlations can
share a scan with complete contributions. [Snapshot eligibility](iceberg-read-pin.md#reusing-event-id-validation) · [Canonical checks and spill settings](../iceberg-optim.md#full-runner-costs-and-bounded-aggregation) · [Catalogue planner](runner-consumer.md#automatically-plan-correlation-scans)

## Distinct cardinality policy

Approximate counting (`distinct_mode=hll`) is the default for `value_count`.
On Antalya 26.6.8.20004, `uniqCombined64(17)` stores up to 16 distinct 64-bit
hashes per group in an array. The 17th distinct hash moves the state to a hash
table. Once the table holds 4,096 distinct hashes, the next insertion switches
to HyperLogLog, even for a duplicate. These thresholds describe the aggregate
state. The latency crossover depends on the workload.
[Aggregate parameters](https://github.com/Altinity/ClickHouse/blob/bc7f520bc366fac69d3ff7323fecc35197a9b2c6/src/AggregateFunctions/AggregateFunctionUniqCombined.h#L56-L70) · [State transitions](https://github.com/Altinity/ClickHouse/blob/bc7f520bc366fac69d3ff7323fecc35197a9b2c6/src/Common/CombinedCardinalityEstimator.h#L86-L115)

`distinct_mode=exact` selects `uniqExact`. Ordinary event counts and
temporal rule-identity counts stay exact. Both modes apply the same key
normalization, NULL handling, windows and input limits. Per-trigger and chained
outputs recompute distinct values over the current replay queue. [ClickHouse aggregate](https://clickhouse.com/docs/reference/functions/aggregate-functions/uniqCombined64)

Estimated results and parents of estimated children carry
`DISTINCT_ESTIMATE_WARNING`. The runner binds the actual mode to the approved
request and run descriptor. A threshold decision can change in either direction,
including subsequent reset, suppression or chained results. Native integers
and canonical strings can produce different estimates for the same exact set.

For an exact decision use exact mode. To confirm an estimated run, authorize a
new logical invocation over the **entire retained source, time window and
dependency graph**. Estimated negatives can include missed findings. The host
must retain mutable hot input independently of its manifest.
`Deployment::prepare_exact_confirmation` checks the retained context.
Legacy deployment bundles restore exact mode.

A one-million-row hot MergeTree probe on two CPUs and 4 GiB compared identical
keys and buckets after two warmups and five rotating samples per route.

| Cardinality profile | Exact median | Combined64 median | Largest observed relative error |
|---|---:|---:|---:|
| Repeated small sets | 123 ms | 114 ms | 0% |
| Four groups of 2,500 values | 125 ms | 136 ms | 0% |
| One group of 1,000,000 unique values | 241 ms | 163 ms | 0.1148% |

For one million unique values, tracked query memory fell from 48.55 MB to
4.26 MB and user CPU from 317 to 253 ms. Error depends on data, representation
and estimator. The earlier local storage comparison used at most two selected values
per group. Its ES|QL `COUNT_DISTINCT` route uses HyperLogLog++ and qualifies only
for the approximate comparison. [Matched results](performance.md#matched-hot-iceberg-and-elasticsearch)

The 1–2-value fixture checks small-group correctness. Both modes return the
same counts. In the alternating hot scan control, the approx median was
0.05 ms slower in one session and 0.46 ms slower in the other.
[Small-group controls](https://github.com/f1b0-gh/rsigma-antalya/pull/66)

### Aggregate projections on hot tables

For a single-source tumbling `value_count` without contribution evidence, a qualified non-null integer or Bool field can use a MergeTree aggregate projection. The result is a bucket, grouping key and distinct count. The host creates the projection on its hot table. Keep the columns used by the detection, the time filter and the grouping in the projection, and include the aggregate for each distinct mode the host serves.

For the benchmark rule that filters on `E`, groups by `User` and counts distinct `Value` integers, both modes can use the following projection.

```sql
ALTER TABLE events ADD PROJECTION p_distinct
(
    SELECT `@timestamp`, E, User,
           uniqCombined64(17)(Value), uniqExact(Value), count()
    GROUP BY `@timestamp`, E, User
);
ALTER TABLE events MATERIALIZE PROJECTION p_distinct;
```

New inserts maintain the projection. Materialization builds it for existing parts. Check `system.query_log.projections` and `read_rows` for the generated query with `optimize_use_projections=1`. The benefit depends on repetition of the full projection key, including the timestamp. A high-resolution event stream with few repeated keys can read almost as many rows as the base table. The benchmark disables projections for scan timings and verifies the selected projection for projected timings. [ClickHouse projections](https://clickhouse.com/docs/data-modeling/projections)

## What the measurements establish

On the 133-pattern string probe, SQL size fell from 315,534 bytes to below
32 KiB. With identical raised parser/AST ceilings, tracked server query memory
fell from about 160 to 8.4 MB for native input and 266 to 21 MB for JSON. A
release converter holding 64 outputs used roughly 5.4 MiB peak RSS for native
input versus 25 MiB, and 5.6 MiB versus 42 MiB for JSON. A separate 20,000-needle
probe reduced SQL from 381,609 to 207,531 bytes. Small rules have no measured
throughput improvement here.

The hot timestamp probe read one of 123 granules for a selective window. A
broad window kept all rows. Direct sliding counts without evidence used about
8 MB of query memory versus 159 MB. For Iceberg pruning and complete runner
findings, use the measurements with those specific outputs. [Hot and Iceberg results](performance.md)

## Shadow-column pruning

The synthetic sudoers fixture compares a nullable file path with an indexed
shadow column on hot MergeTree. The rewrite uses `LIKE` on a lowercased column
for its fixed, nonempty ASCII patterns. It preserves the command-line alternative
and exclusions. Ten controls include uppercase ASCII, Unicode path content,
null, empty and excluded values.

```sql
`linux.file.idx` String MATERIALIZED lower(ifNull(`linux.file`, '')),
INDEX idx_file_shadow `linux.file.idx` TYPE ngrambf_v1(4, 4096, 3, 0) GRANULARITY 4
```

| 50-million-row fixture | Physical result |
|---|---|
| String-layout typed/hybrid, index populated on insert | Both shadow variants returned all 10,396,050 full-rule matches. The common prefix and full rule read all rows. The rare suffix matched 84 and read 65,536 rows (eight granules). |
| Corrected original typed DDL, post-load materialization | The same rare suffix returned 84 matches and read 65,212 rows. The common prefix and full rule read all rows. Identity, fields and rule decisions matched before and after materialization. Compaction ran during the mutations. |
| Original native JSON/hybrid | Exhaustive verification passed at one million rows under the 1 GiB query cap after compaction, including hybrid shadow materialization. At 50 million it exceeded the cap. |

The original nullable `idx_file` definition is refused on Antalya 26.6.8.20004.
Keep the nullable source column and index the non-null shadow. The results cover
physical reads and correctness. The 50-iteration latency comparison and isolated
large-volume backfill cost are unqualified. [Storage limits](known-issues.md#benchmark-json-001-full-population-verification-memory-limit)

## Deployment choices and experimental boundaries

Hosts choose physical order, text indexes, projections, normalizations and
result budgets. The converter installs none of them. Immutable preaggregated
buckets and append-once state have separate laboratory profiles. A retry can
double-count an occurrence in the append-only prototype. [SQL laboratory](../experimental/sql-performance/README.md#coverage)
