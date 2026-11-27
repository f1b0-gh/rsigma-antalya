# Iceberg optimization inventory

This document records the optimization opportunities for RSigma on Antalya,
including Iceberg/Parquet, hot MergeTree and mixed sources. The functional target
is complete Sigma detection and correlation execution, with retained snapshots,
correct windows, occurrence identity and required evidence. Performance must be
compared with pySigma/Elasticsearch only for equivalent inputs and outputs.

This is an inventory of current capabilities and candidates, not a statement that
every listed optimization is implemented or supported by the pinned engine.
Execution plans, raw SQL, samples and run history remain in ignored `local/`.

## Current baseline

The measured engine is **Antalya 26.6.8.20004**. Newer upstream documentation can
describe capabilities absent from this build or different in the Antalya fork.
Verify each reader option, default and executed plan against the actual image.

The maintained runner exposes native timestamp comparisons against typed
microsecond bounds for flat and column-mapped sources. Derived ECSpect timestamps
and explicit logical rule clocks retain their existing validation paths. Source
normalization, tenant filtering, exact duplicate validation and complete
correlation lookbacks remain in place.

The generated-query Iceberg comparison uses 1,048,576 events in four unpartitioned
Parquet files, local RustFS and a REST catalogue. The query server has 4 GiB and
two CPUs; runner limits remain 512 MiB per query, two threads and 30 seconds.
Two fresh service sessions use two warmups and five rotating samples per route.
Client times include HTTP and JSON decoding, excluding fixture preparation,
query export, result sorting and oracle checks.

| Selective query | Previous runner, ms A / B | Native bounds, ms A / B |
|---|---:|---:|
| Detection, cold only | 421.55 / 384.36 | 180.62 / 164.82 |
| Detection, mixed hot/cold | 455.09 / 470.05 | 299.98 / 260.15 |
| Event count with contributions, cold only | 423.54 / 429.71 | 211.42 / 209.51 |
| Event count with contributions, mixed hot/cold | 482.28 / 547.71 | 278.66 / 307.88 |

Selective detection decodes **one instead of 116 Parquet row groups**, reduces S3
read-buffer bytes **32.72 to 4.20 MB**, and reduces S3 read requests **14 to 11**.
**All four files remain candidates.** These counters establish row-group pruning;
they do not establish a file-level pruning improvement or explain every remaining
millisecond. Establishing why those files survive is the first audit priority.

All 160 timed executions pass complete-output admission. Snapshot-append controls
retain the pinned results, and eight deliberate conflicting-identity cases refuse.
A separate four-group fixture verifies absent timestamp statistics in its Parquet
footers: with pruning enabled, both query versions read all four groups, preserve
the eight matching payloads, and return no matches for an outside window.

These are warm-query measurements of the cold storage tier, not cold-cache or
remote-S3 measurements. The larger-window case covers 6.25% of the million-event
dataset. A separate 65,536-event full-span control retains all its row groups and
does not establish a broad-scan speedup. Gains from different cohorts must not be
added together. See [measurements and limits](docs/performance.md#iceberg-source-window-pruning).

## Priorities and status

- **P0:** next audit priority; a suspected avoidable cost or a prerequisite for
  measuring the remaining work.
- **P1:** targeted experiment after establishing the relevant baseline.
- **P2:** broader architecture, persistent state or additional compatibility work.

Priorities express engineering judgment, not measured speedup estimates. A
mechanism being enabled, implemented in a writer or present in a format does not
establish that the query reader uses it. Some candidates already have isolated
probes in the [experimental laboratory](experimental/sql-performance/README.md);
that does not promote them into general runner behavior.

## 1. Eliminate work through Iceberg and Parquet metadata

The levels are distinct: manifest summaries, partition values, file metrics,
Parquet row-group statistics, page indexes, and finally row evaluation. Record
what is skipped at each level rather than treating all of them as one feature.

| ID | Priority | Opportunity | Investigation and admission condition |
|---|---|---|---|
| I01 | P0 | Iceberg file metrics | Inspect `lower_bounds`, `upper_bounds`, value/null counts and field-ID bindings for the actual files. Determine whether their bounds exclude the scan window and whether the reader uses them before opening Parquet data. |
| I02 | P0 | Writer/importer statistics quality | Trace metrics from the writer through import and manifests. Distinguish absent, truncated, overly broad and unused bounds. Configure useful metrics without assuming that every column needs full statistics. |
| I03 | P0 | Partition pruning | Test time partitions and, where justified, tenant/source partitioning. Verify transforms, time zones, negative timestamps, partition evolution and engine support. Avoid excessive partition cardinality. |
| I04 | P0 | Manifest pruning | Test whether manifest-list partition summaries can avoid reading manifests. Count metadata requests and bytes separately from data reads. |
| I05 | P0 | Parquet row-group min/max | Native time bounds already help. Extend qualification to other admissible filters and mapped columns, preserving source and rule semantics. |
| I06 | P1 | Parquet page indexes | Test whether column and offset indexes let the reader skip pages inside surviving groups. Verify that the writer emits them and that range requests avoid the corresponding bytes. |
| I07 | P1 | Parquet Bloom filters | Test selective equality and `IN` predicates on identifiers, hashes or host names. Measure filter-read overhead and false positives. Whole-value Bloom filters do not directly accelerate arbitrary substring searches. |
| I08 | P1 | Dictionary pruning | Test dictionary-encoded columns when min/max is weak. Reader/version support and dictionary coverage must be established; retain a normal scan fallback. |
| I09 | P1 | Deferred column reads | Read filtering columns first and payloads later when supported. The complete identity check and required evidence must remain valid. |
| I10 | P1 | Dynamic join filters | Explore using known join-side keys to prune another read. Check reader support and preserve temporal bounds, multiplicity and correlation semantics. |

Iceberg supports configurable metric modes, including counts, truncated bounds
and full bounds. Parquet reader options cover several independent pruning paths;
the availability of a format feature does not guarantee its use by our engine.
Sources: [Iceberg configuration](https://iceberg.apache.org/docs/latest/configuration/),
[Iceberg specification](https://iceberg.apache.org/spec/),
[ClickHouse Parquet documentation](https://clickhouse.com/docs/reference/formats/Parquet/Parquet).
Dictionary filtering is also described in the
[upstream 26.8 release](https://clickhouse.com/blog/clickHouse-release-26-08);
its availability must not be inferred for our pinned 26.6 build.

## 2. Improve physical data layout

Useful statistics require data whose values can actually be separated by those
statistics. Measure write, maintenance and storage costs alongside query savings.

| ID | Priority | Opportunity | Investigation and admission condition |
|---|---|---|---|
| L01 | P0 | Sort at write time | Compare time/tenant/source and tenant/source/time orders against actual workloads. Narrow file and group bounds should translate into fewer reads. |
| L02 | P0 | Reduce time overlap between files | Avoid having every file span the entire queried period. Quantify overlap and surviving files for narrow and broad windows. |
| L03 | P1 | File sizing | Balance small-file metadata/request overhead against excessive read amplification from large files. Do not choose a universal file size without measurement. |
| L04 | P1 | Row-group and page sizing | Reduce selective-read amplification while charging extra metadata, compression loss and broad-scan costs. |
| L05 | P1 | Sorted compaction | Consolidate files while preserving useful clustering. Fewer files can still produce worse pruning if compaction widens their ranges. |
| L06 | P1 | Manifest organization | Test grouping or rewriting manifest entries around useful partitions/access paths. Confirm that the reader can exploit the resulting organization. |
| L07 | P1 | Native columns for common fields | Avoid repeated JSON extraction and conversions. Preserve missing/null/empty states and the relationship to the original event. |
| L08 | P1 | Compression and encodings | Compare CPU, transferred bytes and dictionary behavior on representative payloads, including high-cardinality strings and large events. |
| L09 | P2 | Delete-file maintenance | Measure amplification from position/equality deletes and possible rewrites. Preserve snapshot retention and replay requirements. |

## 3. Search indexes and candidate selection

Min/max statistics are not a substitute for a search index on arbitrary text.
Likewise, a hot MergeTree index does not automatically exist on Iceberg files.

| ID | Priority | Opportunity | Investigation and admission condition |
|---|---|---|---|
| X01 | P0 hot | Inverted text/ngram indexes | Rare generated substring predicates already benefit in an isolated hot profile. Broaden the rule/data inventory and retain common-match controls. |
| X02 | P1 hot | Ordering, projections and secondary indexes | Match physical access to frequent tenant/time/field predicates. Verify actual selection and account for ingestion and storage costs. |
| X03 | P1 | Stored normalized search values | Avoid repeated transformations where a stored representation has an explicit contract. Preserve Sigma Unicode, case and wildcard semantics. |
| X04 | P2 Iceberg | External fragment/ngram indexes, possibly Puffin | Evaluate mechanisms inspired by `libwildcard`. Bind coverage to the snapshot and integrate candidate lookup explicitly; an index artifact alone is not an Antalya access path. |
| X05 | P2 | Conservative regex/wildcard prefilters | Extract necessary fragments, retain an exact recheck and fall back for unsupported patterns or incomplete index coverage. Never discard a possible match. |

The converter already exposes qualified scalar substring predicates to matching
hot text indexes, but does not create the indexes. Current measurements show
strong selectivity dependence. See [local index results](docs/performance.md#inverted-text-indexes)
and [ClickHouse index guidance](https://github.com/ClickHouse/clickhouse-docs/blob/main/docs/guides/best-practices/skipping-indexes.md).
The separate [libwildcard implementation](https://github.com/f1b0-gh/pg_wildcard/tree/main/libwildcard)
is a source of candidates, not a current RSigma dependency or an equivalent
benchmark. ASCII-oriented filters must not silently replace Sigma Unicode matching.

## 4. Reduce SQL and correlation work

Several native numeric/string/time specializations are already maintained. The
remaining task is to extend admissible profiles or remove demonstrated work, not
to reintroduce those changes as new gains. See [current optimizations](docs/optimizations.md).

| ID | Priority | Opportunity | Investigation and admission condition |
|---|---|---|---|
| Q01 | P0 | Remove expressions hiding physical columns | Extend qualified native predicates and removable identity casts. Confirm folding and pruning in the executed plan; shorter SQL alone is insufficient. |
| Q02 | P0 | Reduce columns actually read | Separate filter, identity, duplicate-validation and evidence requirements. Dropping fields from the exact canonical duplicate comparison changes the contract. |
| Q03 | P1 | Share scans across rules | Batch compatible rules by source, snapshot, tenant, window and data contract. Measure complete batch throughput as well as individual latency. |
| Q04 | P1 | Share extraction and normalization | Decode common fields once when the executed plan really reuses the result. A CTE does not itself prove materialization or reuse. |
| Q05 | P1 | Common candidate prefilter | Reject events that cannot satisfy any participating rule. Preserve conservative coverage and required identity refusals. |
| Q06 | P1 | Two-stage execution | Select candidates, then retrieve full payloads and proofs. Include both stages, snapshot binding and transfer costs in the clock. |
| Q07 | P1 | Reduce sorts, arrays and evidence copies | Use compact intermediate identities where possible, while retaining all required contributions and original-event output. |
| Q08 | P1 | More specialized windows and joins | Extend fast paths only where boundaries, tied timestamps, ordering and occurrence multiplicity remain correct. Existing direct sliding-count gains exclude evidence and do not automatically apply to publishable runner correlations. |
| Q09 | P2 | Persistent preaggregations | Reuse compatible buckets with explicit late-arrival, correction, replay and retention semantics. Count insertion and maintenance costs. |
| Q10 | P2 | Incremental correlation state | Avoid rescanning complete lookbacks while providing expiration, restart, idempotency and source-revision handling. |
| Q11 | P2 | Reusable distinct state | Hybrid HLL is already the default; exact mode remains available. Explore merging compatible sketches or exact states. Do not sum distinct counts across buckets or assume HLL supports subtraction for sliding expiration. |

Exact confirmation of approximate distinct results must replay the complete
retained source/window/dependency graph, not only estimated positives. Approximate
threshold decisions can affect downstream correlations. The maintained pySigma
comparison uses exact RSigma mode and identifies approximate reference routes.

### Identity and evidence constrain pushdown

Source-window filtering is part of the admitted source contract. Arbitrarily
moving a rule predicate before canonical duplicate validation can hide a second,
contradictory copy whose payload does not match the rule. The same issue applies
to candidate indexes, column pruning and deferred payload retrieval.

Removing or relocating that validation requires an upstream integrity guarantee
bound to the retained source, or a design that still checks every relevant copy.
A hash alone is not automatically equivalent to exact canonical comparison.
Correlations must scan their complete history, not just the output interval.

## 5. Reduce storage, runtime and orchestration overhead

| ID | Priority | Opportunity | Investigation and admission condition |
|---|---|---|---|
| E01 | P0 | Decompose residual latency | Separate catalogue resolution, manifests, footers, S3, decoding, duplicate validation, correlation, evidence and transport. Avoid attributing all elapsed time to SQL evaluation. |
| E02 | P0 | Metadata caches | Reuse catalogue/manifest/footer work while preserving the explicitly requested snapshot. Measure current effective cache behavior before adding settings. |
| E03 | P1 | Local range/data cache | Reuse bytes across overlapping windows. Report cold-cache and warm-cache results separately and charge cache capacity. |
| E04 | P1 | S3 range reads and prefetch | Reduce small requests and oversized reads. Inspect transferred bytes and request counts together; prefetch can increase unnecessary traffic. |
| E05 | P1 | Bounded parallelism | Tune file reads, decoding and concurrent queries against CPU, memory and object-store limits. Measure contention and queueing. |
| E06 | P1 | Transport and result consumption | Measure pooling, Arrow streaming, compression, allocations and backpressure. Async execution already exists; async alone does not make one server query faster. |
| E07 | P1 | Compilation/preparation cache | Reuse compatible work with keys covering rules, schema, options and relevant versions. Keep source bindings and authorization current. |
| E08 | P1 | Memory and allocator policy | Address measured purge/page-fault costs under constrained memory. Retaining pages has a memory cost and requires capacity qualification. |
| E09 | P2 | Hot/Iceberg routing | Prefer appropriate retained hot coverage and reduce overlap using a coverage proof. An event-time cutoff alone does not establish disjoint sources. |
| E10 | P2 | Antalya swarm and locality | Distribute useful scan work after reducing unnecessary reads. Charge coordination, network traffic, skew and evidence aggregation. |
| E11 | P2 | Reuse across successive windows | Retain compatible candidates or state with explicit invalidation for snapshots, rules, corrections and authorization context. |

Catalogue caching and metadata prefetch are documented reader mechanisms, but
many optimizations are already enabled by default. Setting an existing default to
`1` is not evidence of a gain. See
[ClickHouse data-lake guidance](https://github.com/ClickHouse/clickhouse-docs/blob/main/docs/use-cases/data_lake/guides/best-practices.md)
and the [measured allocator diagnostic](docs/performance.md#memory-policy-diagnostic).

## Investigation order

1. Explain the four surviving file candidates: inspect actual file metrics,
   partition specs, manifest summaries, predicates and reader behavior.
2. Isolate the missing condition: writer metrics, data overlap, expression shape
   or engine capability. Do not infer a cause from the candidate count alone.
3. Test sorting and partitioning, then page/Bloom/dictionary pruning where useful.
4. Account for the remaining approximately 4.2 MB and object requests in the
   selective fixture; test footer/range-read overhead and deferred payload access.
5. Share compatible scans and decoding across rules before multiplying workers.
6. Qualify persistent state, external indexes and swarm separately when their
   added complexity has a measured justification.

## Promotion and comparison protocol

For each candidate, retain a baseline and change one factor at a time. A
diagnostic with pruning disabled is not the normal engine-default baseline.

| Dimension | Required evidence |
|---|---|
| Functional output | Same event identities, payloads, counts, groups, timestamps and required contributions on every warmup and measured execution. |
| Refusal behavior | Preserve contradictory/empty identity refusals, type drift handling, bounded execution and unsupported-profile refusals. |
| Source correctness | Pinned snapshots, tenant scope, hot/cold overlap, complete lookbacks and applicable delete/schema/partition behavior. |
| Metadata fallback | Missing or insufficient statistics/index coverage retain candidates. Verify actual missing metadata rather than only disabling the reader feature. |
| Access path | Plans plus surviving manifests/files/groups/pages where exposed; distinguish metadata reads from data reads. |
| Physical work | Parquet read/pruned groups, S3 bytes and requests, decoding work, CPU and peak memory. `read_rows` can be post-filter and is insufficient alone. |
| Counter integrity | Every measured query must have relevant physical counters. A query ID or empty event map cannot qualify the campaign. |
| Timing | Server and client latency, queueing and throughput where relevant; preparation, ingestion, indexing, maintenance and cleanup costs reported separately. |
| Reproducibility | Engine/image, writer, schema, source/query/binary hashes, settings, cache state, resources and repeated sessions. |
| Workload coverage | Rare and common matches, narrow and broad windows, large payloads, cardinality variation, one rule and rule batches. |

Use enough samples for any claimed tail-latency result; the current five-sample
series establishes neither production p95 nor capacity. Run timing without
task-owned builds or competing benchmark campaigns. Keep owned resources bounded
and clean them after use; preserve small reports under `local/`.

Report successful tests, expected refusals, ignored tests and unavailable services
separately. Do not assign a speed ratio to a route that fails its semantic oracle.
Promotion means retaining a validated implementation; it does not authorize
publishing, merging, changing production layouts or creating a release.

### Elasticsearch comparison

The current Iceberg improvement is against previous runner SQL, **not against
Elasticsearch**. The existing hot detection comparison returns counts, whereas
the Iceberg detection comparison returns original rows; correlation evidence also
differs. Those timings are not interchangeable.

A new comparison must align the event dataset, tenant/time window, matching
semantics, resource envelope, cache conditions and output requirements. Compare
pySigma-generated routes where supported and label handwritten witnesses
separately. Identify exact versus approximate distinct behavior. Match indexing
and mapping assumptions explicitly, including keyword, wildcard or analyzed text
choices, and charge preparation/storage costs. Separate hot, Iceberg and mixed
profiles. See [the maintained comparison](docs/performance.md).

## Remaining qualification limits

- Derived ECSpect timestamp projections and explicit logical rule clocks do not
  receive the new native source-window specialization.
- The main fixture is unpartitioned. A finite day-partition probe does not qualify
  arbitrary transforms, partition evolution, deletes, external writers or swarm.
- Local object storage and warmups do not reproduce remote-S3 or cold-cache costs.
- The current engine boundary inventory uses integral-second row values with
  fractional bounds; actual fractional stored-value controls remain to be added.
- All matching events in the mixed performance fixture also occur in the hot
  overlap. A cold-only matching event in that mixed control remains to be added;
  cold-only queries are measured separately.
- General persistent incremental state, external lake indexes and automatic
  production layout installation are not established capabilities of this change.

## Reproduction entry points

- [Runner-generated snapshot benchmark and missing-statistics control](experimental/sql-performance/README.md#runner-generated-iceberg-scans).
- [Experimental opportunity probes](experimental/sql-performance/README.md#coverage).
- [Standard RSigma/pySigma benchmark](tests/performance/README.md).
- [Runner setup and functional checks](rsigma-antalya-runner/README.md).
- [Current optimization eligibility and distinct policy](docs/optimizations.md).

Use new output directories under ignored `local/`. Preserve the pinned upstream
workflow and dependency boundaries. The consumer still owns finding publication,
including any triage stage and the chosen PostgreSQL or Elasticsearch destination;
scan optimization does not move that responsibility into the runner.
