# Iceberg optimization inventory

This document records the optimization opportunities for RSigma on Antalya,
including Iceberg/Parquet, hot MergeTree and mixed sources. The functional target
is complete Sigma detection and correlation execution, with retained snapshots,
correct windows, occurrence identity and required evidence. Performance must be
compared with pySigma/Elasticsearch only for equivalent inputs and outputs.

This is an inventory of current capabilities and candidates, not a statement that
every listed optimization is implemented or supported by the pinned engine.
Execution plans, raw SQL, samples and run history remain in ignored `local/`.

The [README table](README.md#performance-comparison) is the matched storage
comparison. The [broad-scan layout qualification](#qualified-broad-scan-layout)
below measures its physical optimization; runner and full-output probes have
different contracts and clocks.

## Runner scan qualification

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
millisecond. The access-path audit below explains this fixture limitation.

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

## Access-path audit: metrics, layout and transport

The separate access-path fixture contains 262,144 events, one per second, with a
256-byte payload in addition to the event fields. It compares four physical
layouts on the same logical events: ClickHouse-written contiguous files,
PyArrow-written contiguous files, PyArrow-written interleaved files, and a day
partition rewrite of the contiguous PyArrow files. Each initial layout has four
files and 32 row groups; the day rewrite has seven files. This is a different
cohort from the million-event baseline above; do not combine their timings.
The server remains limited to 4 GiB/two CPUs and generated queries to
512 MiB/two threads/30 seconds. Query, condition, uncompressed and filesystem
caches are disabled; metadata and OS caches can be warm. Other host workloads
remain active. These are local-S3 diagnostics, not remote-S3 or cold-cache tests.

### Why four files survived

The original writer supplies valid, disjoint timestamp lower/upper bounds but
omits `null_count` in Parquet and the resulting Iceberg field metrics. The
`ts` field is required and its field ID and signed microsecond bounds are valid.
The min/max pruning implementation referenced by this engine's build metadata
requires an explicit zero null count before excluding a file. Requiredness alone
does not satisfy that check. Native and literal timestamp predicates reproduce
the same four surviving files, so generated parameter syntax is not the cause.
See the pinned [manifest pruning implementation](https://github.com/Altinity/ClickHouse/blob/bc7f520bc366fac69d3ff7323fecc35197a9b2c6/src/Storages/ObjectStorage/DataLakes/Iceberg/ManifestFilesPruning.cpp).

PyArrow 20 writes explicit zero null counts for these same required fields; the
importer preserves them in the manifests. On the contiguous layout, Antalya
then prunes three of four files and reads one row group. Disabling
`use_iceberg_partition_pruning` on those **same unpartitioned files** restores
four candidates and eleven S3 read requests instead of five. On this build the
setting gates file min/max pruning too. The similarly named
`allow_experimental_iceberg_read_optimization` is not an equivalent control.

The corrective action belongs at the writer/importer boundary: preserve valid
bounds, field IDs and observed null counts. Verify existing files and rewrite
where necessary. Do not fabricate zero null counts for unknown or nullable data.
Changing writers also changes encoding and physical layout, so a writer-to-writer
latency difference cannot be attributed solely to that metric.

Two further writer controls rule out shortcuts on the pinned engine. Setting
`output_format_parquet_use_custom_encoder=0` still produces absent timestamp
null counts and four surviving file candidates. The generated detection and
correlation queries retain their complete outputs across 45 timed checks, but
this setting does not repair file pruning. Making the timestamp nullable with
`toNullable(ts)` does produce an observed zero null count; however, the resulting
`Nullable(DateTime64(...))` schema is refused by the runner's flat-source contract.
It is not an admissible replacement for the required timestamp. Preserve that
refusal: fix statistics while retaining the schema contract, or qualify a reader
change that uses requiredness correctly. Neither writer shortcut is promoted.

### Layout and reader results

Two fresh sessions, two warmups and five rotating samples per route give these
client medians, including HTTP and JSON decoding. The selective window covers
512 seconds; the broader window covers the first 65,536 events (25%). Every
execution checks the complete matching payloads, not only counts.

| Layout | Selective ms A / B | Broader ms A / B | Selective candidate files / decoded groups |
|---|---:|---:|---:|
| ClickHouse contiguous, missing null counts | 141.86 / 134.69 | 549.54 / 607.84 | 4 / 1 |
| PyArrow contiguous, explicit zero null counts | 111.81 / 106.22 | 510.79 / 576.26 | 1 / 1 |
| PyArrow interleaved | 171.46 / 170.63 | 491.90 / 622.42 | 4 / 4 |
| Day rewrite of PyArrow contiguous files | 95.25 / 98.87 | 537.99 / 562.14 | 1 / 1 |

Within the same contiguous PyArrow snapshot, disabling file pruning changes the
selective reader-control medians from **104.51 to 125.37 ms** in A and **109.53 to
138.18 ms** in B. Sorted versus interleaved files demonstrate the benefit of
reducing time overlap. There is no consistent broader-window advantage across
layouts. The day rewrite changes file/group sizes and writer behavior as well
as partitioning; its recorded exclusions are `IcebergMinMaxIndexPrunedFiles`,
so this does not isolate a partition-transform speedup. Preparation takes
21–29 seconds for the initial layouts and an additional 32–46 seconds for the
day rewrite, excluding service startup; these are fixture costs, not ingestion
throughput estimates. Partition evolution, multiple tenants and delete files
remain unqualified.

Page indexes are present. Disabling page filtering increases the contiguous
PyArrow selective `ParquetRowsFilterExpression` counter from 2,048 to 16,384,
but leaves S3 bytes and requests unchanged. These are filter-work counters,
not unique event counts. ClickHouse-written files also contain Bloom filters.
For a native equality witness on a high-cardinality hash, enabling them reduces
`ParquetDecodingTasks` from 144 to 50 while all eight groups remain counted as
read. S3 bytes are unchanged and medians are **109.68 ms enabled versus 107.80 ms
disabled** in that session. The generated rule still performs its full canonical
identity check: its 453.74 ms result cannot be replaced by that 109.68 ms witness
without proving the same refusal behavior. PyArrow files have no Bloom filters
in this fixture. Presence and reduced decoding do not establish a latency win.

The additional buffer controls in session B expose substantial over-reading:

| Contiguous PyArrow, selective | S3 buffer bytes | S3 read requests | Median ms |
|---|---:|---:|---:|
| Default | 3,293,966 | 5 | 109.53 |
| 64 KiB remote buffer and seek threshold | 187,755 | 8 | 121.41 |

On the broader window, the same smaller-buffer combination changes **531.97 to
738.74 ms**, with requests increasing from 5 to 21. The ClickHouse-written
layout also slows on its broader control (526.45 to 596.14 ms). Smaller reads
therefore remain an experiment, not a default. Disabling remote prefetch reduces
selective requests and has a promising single-session result, but lacks a
broader-window and remote-S3 qualification. Footer size changes do not reduce
bytes in these warm metadata-cache runs. Keep the existing page/Bloom defaults;
no new global reader setting is promoted by this audit.

### Payload retrieval and shared scans

A separate 65,536-event fixture uses an 8,192-event window, the same 256-byte
payload, a pinned Iceberg snapshot and an identical hot MergeTree copy ordered
by `(tenant, ts, id)`. The hot SQL is a physical-source substitution witness,
not a restored runner source manifest. Two fresh sessions each use two warmups
and five rotating samples; all requested event fields are returned.

| Route | Iceberg ms A / B | Hot ms A / B |
|---|---:|---:|
| One rule, full payload | 164.45 / 153.95 | 79.90 / 100.63 |
| One rule, validated candidates then payload lookup | 242.62 / 234.00 | 108.05 / 108.50 |
| Two rules, separate scans | 472.56 / 477.52 | 286.65 / 299.55 |
| Two rules, shared scan | 312.50 / 314.72 | 243.75 / 236.58 |

The two-stage route includes both HTTP queries. Its first stage must still read
the fields needed for canonical duplicate validation, so it adds a lookup without
removing that work. An additional candidate-first shortcut filters on the rule
before validation. A contradictory duplicate outside that rule is then silently
accepted: this route is rejected for promotion regardless of its latency.
Full, validated two-stage and shared routes all refuse that duplicate in both
sessions (six expected refusals).

The shared prototype retains the generated source prefix and evaluates two flat
detection predicates in one scan, returning each match with its rule ID. Physical
counters confirm reuse: Iceberg reads two groups/6.59 MB/ten S3 requests for
separate scans versus one group/3.29 MB/five requests for the shared scan. Hot
reads two marks/16,384 rows versus one mark/8,192 rows. This is a **33.9–34.1%**
Iceberg and **15.0–21.0%** hot batch latency reduction for these two rules.

The runner now provides an explicit bounded flat-detection batch API with
source/snapshot/tenant/window and settings compatibility, immutable membership,
one physical authorization and rule-specific Arrow output. See the
[consumer contract](docs/runner-consumer.md#share-a-scan-across-detections).
The catalog planner also shares compatible fixed-window count and distinct-count
correlations, including their complete contributions; other correlation profiles
remain individual queries. Native Iceberg qualification compares
individual and shared occurrence identities on two pinned snapshots; repeated
actual generated SQL checks preserve complete payloads and contradictory-duplicate
refusals with JIT off/on. The timing figures above remain the two-rule prototype's
measurements; they do not establish the capacity of the runner API or a larger batch.
The exact identity check remains necessary unless a separately qualified source
contract establishes equivalent integrity before rule filtering.

### Runner batch sizing

The runner keeps **16 rules per scan by default**, with an explicit supported
ceiling of **64**. This is a grouping limit, not a limit on the rule catalog.
Larger groups need compatible contexts and adequate host output budgets. The
figures below qualify flat detections; compatible correlations have a separate
shared planner. Neither path silently raises execution limits.

Two fresh sessions execute the same **64-rule catalog**, changing only the group
size. The source contains 65,536 events in four contiguous PyArrow 20 files,
with valid timestamp/null metrics. Each logical run returns all original fields
and rule matches, including overlaps and an empty member. The local Antalya/S3
fixture has 4 GiB/two CPUs; queries retain the runner's 512 MiB/two-thread limits.
One warmup and three rotating samples per route produce the following **client
median milliseconds, A / B**, including HTTP, JSON decoding and rule dispatch:

| Predicate/window | Individual | Groups of 2 | Groups of 4 | Groups of 8 | Groups of 16 | Groups of 32 | Group of 64 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Literal, 512 events | 3567 / 3864 | 2110 / 2037 | 1292 / 1477 | 1087 / 1109 | 878 / 980 | 808 / 886 | 779 / 1003 |
| Literal, 8,192 events | 6617 / 6268 | 3809 / 4089 | 2646 / 2625 | 2281 / 2054 | 1899 / 1692 | 1789 / 1554 | 1724 / 1497 |
| Regex, 8,192 events | 6156 / 6788 | 3615 / 4259 | 2581 / 2485 | 1959 / 1931 | 1599 / 1487 | 1650 / 1427 | 1243 / 1446 |
| Dense overlap, 512 events | 3555 / 3332 | 2266 / 2068 | 1787 / 1550 | 1346 / 1203 | 1196 / 953 | 1121 / 949 | 1066 / 981 |

These profiles return 3,547 / 57,482 / 25,003 / 31,248 complete rule/event rows.
Literal and regex profiles use distinct patterns; the dense profile deliberately
repeats its predicate across many rules to exercise output expansion. All **224
catalog executions (4,064 SQL queries, including warmups)** match the independent
oracle. The individual and grouped queries run sequentially: this does not compare
against an independently tuned concurrent scheduler.

Grouping by 16 reduces 64 Parquet group reads to four; grouping by 64 reduces them
to one. Between 16 and 64, S3 read requests fall from 16 to four, while query-log
peak memory rises from approximately **22–39 MB to 80–103 MB**. Literal SQL grows
from about **38 KB at 16 to 147 KB at 64**. The wider group is faster for both
broad-window profiles in both sessions, but is slightly slower for the short and
dense windows in session B. This supports an explicit wider option, not a universal
64-rule default.

The group-of-64 JSON responses range from 1.59 MB to 25.85 MB. JSON bytes are not
Arrow allocation sizes, but they illustrate why SQL latency alone cannot qualify
the default **8 MiB per-attempt / 4 MiB per-Arrow-batch** result budget. The host must
select groups and explicit bounded budgets. Real Arrow tests separately qualify
64-member dispatch, genuine rule/event identities, zero-match completion and
budget ownership on small pinned snapshots; they are not large-output throughput
measurements. Preparation, SQL export, final ordering and oracle validation are
outside the benchmark timer. No new Elasticsearch ratio follows from this test.
See the [reproduction commands](experimental/sql-performance/README.md#runner-batch-sizing).

### Transport ownership

The runner's Antalya route already uses asynchronous clients: `antalya-rs`
provides pooled `reqwest` for Antalya control HTTP and `clickhouse::Client` backed
by a pooled Hyper client for Arrow query responses. The runner's `Catalogs` owns
a separate pooled `reqwest` client for catalogue HTTP. The upstream CLI's `ureq` calls
serve schema/status/reload/visibility/metrics utilities. Replacing those calls
with `reqwest` would not change hot or Iceberg query execution.

The HTTP diagnostic therefore compares reused and fresh Python `requests`
sessions on identical generated queries and full JSON responses. It measures
session lifecycle, including fresh session/client construction and session close,
not Rust library performance, Arrow decoding or bounded
concurrent runner throughput. A Rust transport replacement is not justified by
this audit; production concurrency, connection limits, cancellation and decoding
need their own measurements if transport remains significant.

The Python pooling probe gives these client medians (sessions A / B):

| Tier | Reused session, ms | Fresh session per query, ms |
|---|---:|---:|
| Iceberg | 179.33 / 179.59 | 170.78 / 156.39 |
| Hot | 78.03 / 76.34 | 81.67 / 82.83 |

Compare these with each query's server duration, not with a separate timing series.
In session A the median client-minus-server gap is 6.33/6.56 ms on Iceberg and
4.27/7.67 ms on hot (reused/fresh). Server variation dominates the Iceberg
comparison. These five-sample local HTTP series do not establish a production
throughput gain, TLS behavior or a reason to change the Rust query transport.

Across both layout sessions and both pipeline sessions, 450 timed results pass
full-output admission, with query-log counter coverage. The broader buffer and
point/Bloom diagnostics occur only in the second layout session and are not
independent replicated speedup claims. No new Elasticsearch ratio is inferred.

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

### P0 disposition

The immediate order is **producer statistics and layout → catalogue overhead →
reader capability gaps**. Increasing batch width does not repair these costs.

| P0 IDs | Current finding | Next acceptance gate / owner |
|---|---|---|
| I01, I02 | A scoped [ECSpect writer correction](patches/ecspect/README.md) emits bounded chunk statistics for nonrepeated admitted scalar leaves. Actual corrected Rust files survive no-copy import with useful Iceberg metrics: narrow/crossing/broad windows read 1/2/4 files out of 4 with exact logical results. | Qualify deployment adoption and additional physical types/clocks. Repeated, float and decimal leaves remain excluded; this is not a general native-clock or ingestion-throughput claim. |
| L01, L02 | Time-first layout reads 1 instead of 2 files and about half the S3 bytes in the controlled narrow window. Two fresh sessions do not show a consistent latency gain. | An explicit bounded ECSpect clustering API now groups original row indices by time and optional epoch-aligned bands; native writer roundtrips and observed bounds are tested. Host adoption, write cost, late-file compaction and broader tenant workloads remain to qualify; no universal default. |
| I03 | The hour rewrite preserves complete pre-epoch outputs but creates 8 files instead of 4. Exclusions register as file min/max pruning; the partition-pruned counter remains zero. | No isolated partition-transform speedup is established. Keep evolution and delete qualification open; do not promote hour partitioning globally. |
| I04 | A conservative [C++ prototype](experimental/iceberg-manifest-pruning/README.md) and real Avro diagnostic can exclude 2 of 4 manifests for the tested window. The engine still opens those manifests. | Keep the supported engine unchanged. Ask Antalya about supported/upcoming manifest-summary pruning and a focused upstream contribution; see [questions](antalya-question.md). No engine gain is claimed by the standalone helper. |
| I05, Q01 | Native timestamp bounds are maintained. Extra casts and other mapped filters are candidates, not demonstrated remaining wins. | Inspect actual actions/read counters for each admitted physical type; retain fallback and required refusals. Never push an arbitrary rule filter ahead of canonical identity validation. |
| Q02 | Exact duplicate validation needs every canonical field; the tested candidate-first route misses contradictory copies, and the valid two-stage route is slower. | Preserve current complete validation. Any narrower path needs an explicit source integrity contract or equivalent full validation, not a blanket column drop. |
| E01, E02 | A five-second engine metadata TTL still requests REST table metadata once per query. Old/new/old pins remain correct; both cached/fresh reads refuse a removed table with `UNKNOWN_TABLE`. | The opt-in [explicit read binding](docs/iceberg-read-pin.md) avoids engine REST resolution while preserving fresh host catalogue and physical-source checks. It requires immutable host-owned metadata, table and named collection; the ordinary DataLakeCatalog route is unchanged. See the qualification below and [upstream questions](antalya-question.md). |
| X01 (hot) | Qualified inverted indexes help rare predicates, not all selectivities. | Continue the hot inventory separately; do not treat this as an Iceberg index or extrapolate a new Elasticsearch ratio. |

The retained baseline diagnosis combines source inspection with direct footer
inspection by pinned Antalya of two unchanged regression files: the Rust-written
[`ecspect-native` fixture](rsigma-antalya-runner/tests/fixtures/ecspect-native/README.md)
has no statistics in any of its 38 column chunks; the Python-written
[`ecspect-scalar` fixture](rsigma-antalya-runner/tests/fixtures/ecspect-scalar/README.md)
has statistics in all 17, including a zero null count and bounds for its string
clock. Both contain four rows in one row group. They have different schemas and
are not a performance comparison. This does not establish which writer the
production ingestion deployment uses. The bounded reader, nested representations
and field-ID binding must remain valid when enabling statistics; turning on
all-column statistics indiscriminately is not an admitted fix. In particular,
statistics alone do not make a nested/string clock usable by a native timestamp
predicate: its qualified physical expression must also reach the reader.

The corrected writer keeps its physical layout, field IDs and row order. It
records observed null counts and min/max statistics on admitted leaves. UTF-8
statistics are omitted for a physical column if any non-null value in the batch
exceeds 64 bytes: Parquet truncation alone cannot guarantee a hard bound.
Repeated-leaf statistics remain disabled. Tests cover canonical roundtrips,
nullable scalar values, exact short-string bounds and lossless omission of
long-string statistics, including unincrementable Unicode prefixes. In a separate
1,024-row, four-file qualification using **actual corrected Rust output**, the
nested PID intervals `[0,16)`, `[250,270)` and `[0,1024)` read respectively
**1 / 2 / 4 files and row groups**, with **3 / 2 / 0 files pruned** by Iceberg.
The three complete logical result sets match their independent oracle. This
qualifies nested integer file pruning, not a latency comparison with the distinct
flat Python fixture or a general Sigma source-admission change.

For manifest pruning, this is a scoped conclusion from the pinned
[iterator](https://github.com/Altinity/ClickHouse/blob/bc7f520bc366fac69d3ff7323fecc35197a9b2c6/src/Storages/ObjectStorage/DataLakes/Iceberg/IcebergIterator.cpp)
and [manifest-list cache representation](https://github.com/Altinity/ClickHouse/blob/bc7f520bc366fac69d3ff7323fecc35197a9b2c6/src/Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h).
File pruning after a manifest has been read is distinct from avoiding that
manifest read. No manifest-summary pruning gain is currently measured.

A separate **16,384-event layout qualification** uses the same generated
complete-payload query on owned snapshots. It preserves all late/out-of-order
rows, an 87.5%/12.5% tenant skew and signed pre-epoch microsecond timestamps.
Two fresh sequential sessions use one warmup and three rotating measured samples
per route, on the pinned 4 GiB/two-CPU local service and shared host. These short
series establish physical behavior, not production tail latency. They are
independent of the different 65,536-event workload below.

| Layout | Narrow files / row groups | Narrow S3 bytes, approx. | Narrow client ms A / B | Broad client ms A / B |
|---|---:|---:|---:|---:|
| Arrival order | 2 / 2 | 347,300 | 58.24 / 77.65 | 107.66 / 155.64 |
| Time first | 1 / 1 | 174,800 | 67.01 / 83.85 | 118.03 / 139.03 |
| Tenant first | 2 / 1 | 348,600 | 59.91 / 86.58 | 125.75 / 142.81 |
| Hour rewrite | 1 / 1 | 25,100 | 57.93 / 80.46 | 149.32 / 136.81 |

The narrow majority-tenant window is 128 seconds before the epoch. The minority-
tenant control reads one file and one group for every layout. Broad windows read
all 4 unpartitioned files (16/16/14 groups for arrival/time/tenant) or all 8 hour-
partitioned files (8 groups). S3 bytes include metadata traffic. Stored data sizes
are 690,162 / 690,221 / 691,794 / 713,027 bytes respectively; the hour rewrite has
six partitions. Preparation, upload and import costs are recorded separately;
startup order and rewriting shared inputs prevent treating them as ingestion
throughput measurements. Lower read volume is real, but it does not establish a
consistent latency win on this small fixture. No global sort/partition change is
made automatically in the runner or writer. An explicit bounded producer layout plan is available in the [second ECSpect patch](patches/ecspect/README.md#explicit-clustering).

The opt-in [read binding](docs/iceberg-read-pin.md) and the actual Rust clustering
API have a separate 1,024-row qualification, with 36 complete-result checks across
arrival-order/clustered files and catalogue/pinned routes. In the narrow window,
clustering reduces file and row-group reads from **2 to 1**. On the same clustered
snapshot, the ordinary schema-plus-data path makes **two engine REST metadata
requests**; the explicit binding makes **zero**. Both retain **one fresh host REST
observation**, so the measured request budget falls from **3 to 1 per checked scan**.
Crossing and broad windows continue to read 2 and 4 files. No result is admitted
from counters alone.

This is a restricted host integration, not a new global default. The qualified
engine refuses `MODIFY_SETTING` on Iceberg storage (code 48). A schema-copy
`CREATE TABLE ... AS` also refuses the existing Iceberg path (code 57); that is not
the schema-inference DDL emitted by the read-pin API. Retain each binding until
all its users finish. Two generated aliases at the same root pass independent
old/new/old snapshot checks (1,024/2,048/1,024 complete fixture rows); dropping the
newer alias preserves the older result and source-object hashes. The host must
retain the metadata object, snapshot, physical binding and named collection.
A pointer that leaves current metadata/history is conservatively refused. The
ordinary catalogue route remains available for incompatible binding or
lifetime requirements; these restrictions and possible alternatives are in
[the questions for Antalya](antalya-question.md). Manifest-summary pruning remains
unimplemented in the engine used here.

The small fixture's timings are diagnostic only: the clock includes fresh REST,
schema/physical inspection and SELECT HTTP calls, but excludes provisioning, LO
admission and completion receipts. Shared-host load and a single short series do
not establish production tail latency or a new Elasticsearch ratio.

With the same pinned time layout, the default/five-second metadata TTL gives
**67.50/67.47 ms** in session A and **72.42/66.84 ms** in B. Every measured query
still performs **one REST table-metadata request**. The old/new/old snapshot
control returns the exact expected rows; deletion of the owned catalogue entry
produces HTTP 404, code 60 (`UNKNOWN_TABLE`) for both cached and fresh requests.
The hardened laboratory rejects successful reads or unrelated errors in that
control. This does not qualify retention changes or general multi-tenant
authorization. TTL remains experimental and is not enabled by default.

Four separately committed manifests provide a real summary-control fixture.
The standalone predicate retains two and excludes two, with each exclusion
independently confirmed by the full file bounds. Unknown/null flags, invalid
signed partition domains, unsupported transforms, deletes and unqualified
bindings retain candidates. Full engine results remain exact, but the pinned
reader still opens all four manifests: **reader integration is outstanding**.

In the two existing selective sorted-layout sessions, median counters show six
Iceberg metadata-cache hits and one Parquet metadata-cache hit per query, with
zero misses. REST table metadata is still requested once per query, consuming
**15.79 / 17.34 ms** in its dedicated counter, against **109 / 105 ms** median
server duration and **111.81 / 106.22 ms** client duration. Metadata update and
iterator initialization are each below 0.5 ms; Avro parsing is zero in these warm
samples. These counters identify work to investigate: overlapping CPU/IO timers
must not be summed or subtracted to manufacture a residual SQL time. In particular,
changing the HTTP client does not explain this server-side catalogue request.

A separate **single-session cache control** uses 65,536 events in four
ClickHouse-written files, eight row groups and a 512-second window. It reuses the
retained generated detection SQL with fixture snapshot pins, compares complete
original rows against the oracle, and retains the same 4 GiB/two-CPU service and
512 MiB/two-thread query limits. One warmup and three rotating measured samples
per route give:

| Metadata caches | Client median ms | Median S3 read requests | Median Avro parses |
|---|---:|---:|---:|
| Existing defaults, both enabled | 105.35 | 10 | 0 |
| Iceberg disabled | 137.18 | 22 | 3 |
| Parquet disabled | 120.03 | 10 | 0 |
| Both disabled | 169.65 | 22 | 3 |

All 16 executions return the same eight complete matches and decode one Parquet
row group. After appending a matching event, cache-enabled old/new/old snapshot
queries return **8 / 9 / 8** complete rows. This validates that replay control on
this fixture, not arbitrary schema evolution, retention or authorization changes.
Disabling a cache does not increment its miss counter; read/parsing counters are
needed to interpret the control. Keep both existing defaults. No new cache
setting is promoted, and these SQL HTTP/JSON measurements exclude Rust runner
preflight, ingestion, conversion and downstream delivery.

## 1. Eliminate work through Iceberg and Parquet metadata

The levels are distinct: manifest summaries, partition values, file metrics,
Parquet row-group statistics, page indexes, and finally row evaluation. Record
what is skipped at each level rather than treating all of them as one feature.

| ID | Priority | Opportunity | Investigation and admission condition |
|---|---|---|---|
| I01 | P0 | Iceberg file metrics | Missing explicit zero null counts identified in the fixture; see the access-path audit above. Inspect `lower_bounds`, `upper_bounds`, value/null counts and field-ID bindings for the actual files. Determine whether their bounds exclude the scan window and whether the reader uses them before opening Parquet data. |
| I02 | P0 | Writer/importer statistics quality | PyArrow/importer control preserves zero null counts and enables file pruning; the scoped native Rust scalar correction is also qualified above. Broader producer types/deployment remain open. Trace metrics from the writer through import and manifests. Distinguish absent, truncated, overly broad and unused bounds. Configure useful metrics without assuming that every column needs full statistics. |
| I03 | P0 | Partition pruning | Test time partitions and, where justified, tenant/source partitioning. Verify transforms, time zones, negative timestamps, partition evolution and engine support. Avoid excessive partition cardinality. |
| I04 | P0 | Manifest pruning | Pinned iterator/cache inspection finds no summary predicate before opening each matching-content manifest. A reader change or new build needs multi-manifest qualification; count metadata requests separately from data reads. |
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
| L01 | P0 | Sort at write time | Contiguous/interleaved fixture measured; no universal layout promoted. Compare time/tenant/source and tenant/source/time orders against actual workloads. Narrow file and group bounds should translate into fewer reads. |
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
| Q03 | P1 | Share scans across rules | Maintained explicit flat-detection batching supports 16 members by default and up to 64. The combined million-event catalog below qualifies concurrent HTTP execution at 1/2/4 requests with complete original payloads; large-output Rust Arrow throughput remains unqualified. Batch only compatible source, snapshot, tenant, window and data contracts. |
| Q04 | P1 | Share extraction and normalization | Decode common fields once when the executed plan really reuses the result. A CTE does not itself prove materialization or reuse. |
| Q05 | P1 | Common candidate prefilter | Reject events that cannot satisfy any participating rule. Preserve conservative coverage and required identity refusals. |
| Q06 | P1 | Two-stage execution | Select candidates, then retrieve full payloads and proofs. Include both stages, snapshot binding and transfer costs in the clock. |
| Q07 | P1 | Reduce sorts, arrays and evidence copies | Use compact intermediate identities where possible, while retaining all required contributions and original-event output. |
| Q08 | P1 | More specialized windows and joins | Extend fast paths only where boundaries, tied timestamps, ordering and occurrence multiplicity remain correct. Existing direct sliding-count gains exclude evidence and do not automatically apply to publishable runner correlations. |
| Q09 | P2 | Persistent preaggregations | Reuse compatible buckets with explicit late-arrival, correction, replay and retention semantics. Count insertion and maintenance costs. |
| Q10 | P2 | Incremental correlation state | Avoid rescanning complete lookbacks while providing expiration, restart, idempotency and source-revision handling. |
| Q11 | P2 | Reusable distinct state | Approx distinct is already the default; exact mode remains available. Explore merging compatible sketches or exact states. Do not sum distinct counts across buckets or assume HyperLogLog supports subtraction for sliding expiration. |
| Q12 | P1 | Reduce generated predicate syntax | The literal batch grows from about 38 KB at 16 rules to 147 KB at 64. Generic canonical float-text fallback syntax is repeated even for bound String fields, where the engine can fold it. Evaluate schema-qualified rendering or shared expressions with type-drift refusals; measure planning and execution separately before attributing a gain. |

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

1. Preserve the qualified scalar statistics and native timestamp predicates;
   apply bounded clustering and compaction only against the deployment's actual
   narrow/broad windows, payload sizes and write budget.
2. Inspect file/group/page candidates and object requests on the resulting
   layout. Cached metadata does not remove per-file HEAD work, and a Bloom/page
   setting does not establish that an index was emitted or used.
3. Keep compatible rule batching and explicit metadata bindings available, with
   fresh host authority/schema checks. Qualify their combined cost with real
   output volumes; the simple count comparison excludes that host work.
4. Resolve manifest-summary and reader-capability questions with Antalya before
   maintaining an engine fork. See [the concrete questions](antalya-question.md).
5. Treat persistent state, external indexes, deletes, cross-window reuse and
   swarm as separate source/lifecycle contracts. They need implementation and
   correctness qualification, not a benchmark setting change.

### Disposition of the remaining inventory

The inventory is not a list of settings that can all be enabled safely. Its
remaining work falls into the following concrete scopes; results for the bounded
layout/reader experiments are reported separately below.

| Priorities | Current disposition and next qualification boundary |
|---|---|
| I01–I02 | Corrected scalar producer statistics and import preservation are qualified. Deploy the scoped ECSpect correction and qualify additional physical types before expanding its contract. |
| I03–I04, L06 | Partition rewrites do not isolate a transform gain; manifest-summary exclusions are still a standalone diagnostic. Engine integration/support remains a question for Antalya. |
| I05–I08 | Native bounds are maintained. The laboratory records page-index presence and tests page/offset controls, Bloom presence/absence controls, and dictionary/codec variants. Feature flags alone are insufficient evidence of pruning. |
| I09, Q02, Q06 | Full canonical duplicate validation is mandatory without a stronger source-integrity contract. The qualified two-stage path was slower; silently dropping validation columns is not an optimization. |
| I10, Q08 | Dynamic join filters and new temporal specializations need per-rule proofs for boundaries, ties, multiplicity and evidence. Broad fixed-bucket timings do not qualify those paths. |
| L01–L05 | Explicit physical profiles cover ordering, file count, group/page sizes and compaction tradeoffs. Apply measured profiles to this fixture; production adoption still needs realistic payloads, arrival disorder, ingestion and compaction costs. |
| L07, X03 | The matched fixture already uses native typed columns and explicit normalization contracts. It does not measure a remaining JSON-extraction cost. Broader mappings must preserve missing/null/empty and Sigma string semantics. |
| L08 | Compression and dictionary choices are measured alongside the layout. Retain a codec/encoding change only when its latency, CPU and storage tradeoff wins on the target distribution. |
| L09, E11 | Delete maintenance and cross-window reuse require snapshot retention, corrections and invalidation qualification. The append-only old/new/old control is insufficient for these lifecycle changes. |
| X01–X02 | Qualified hot text-index paths remain available. They are not Iceberg indexes and their timings do not transfer to the lake comparison. |
| X04–X05 | External fragment/Puffin indexes and conservative wildcard candidates need complete snapshot-bound coverage, an actual reader integration and an exact recheck. No automatic lake access path is implemented. |
| Q01, Q04–Q05, Q07, Q12 | Native predicates and existing SQL specializations remain maintained. Inspect executed plans before removing expressions or evidence; the matched queries are small, while repeated syntax in large rule batches is a separate planning-cost candidate. |
| Q03, E05 | Batching and bounded concurrent HTTP execution are qualified in the separate full-output catalog benchmark. File/decode/block controls are tested here; neither result sets a global concurrency default or qualifies Rust Arrow throughput. |
| Q09–Q11 | Approx and exact distinct execution are maintained. Persistent aggregates/sketches and incremental state still need late-arrival, replay, expiration and correction contracts; distinct states cannot simply be subtracted across windows. |
| E01–E02 | Direct metadata bindings remove engine REST resolution; ordinary catalog access and fresh host checks remain. Existing metadata caches already help. Do not attribute overlapping IO/CPU timers to independent wall-time stages. |
| E03–E04 | Local byte-cache and range/prefetch controls have separate cold/warm/off evidence. Object-version validation, capacity, remote latency and retention remain deployment qualifications; caching does not eliminate all HEAD work. |
| E06–E08 | Async transport, compilation-cache diagnostics and the allocator investigation already exist. Current clocks exclude compilation and full Arrow/triage/delivery; their remaining throughput and memory qualifications need those actual boundaries. |
| E09–E10 | Hot/lake routing and swarm need coverage proofs, locality, coordination and complete evidence aggregation. A local single-engine storage comparison cannot promote either architecture. |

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

The [matched hot/Iceberg/Elasticsearch comparison](docs/performance.md#matched-hot-iceberg-and-elasticsearch)
uses the same million-event fixture and output contracts on all routes. It reports
hot MergeTree, explicit Iceberg metadata binding, REST-catalogue Iceberg, and
admitted pySigma Elasticsearch queries, with separate exact and approximate
distinct rows. This is a full-span query-latency comparison on local S3, including
HTTP/JSON decoding and engine metadata work. It excludes host source checks and
the full runner/triage/delivery pipeline.

The selective Iceberg and combined rule-catalogue benchmarks elsewhere in this
file return full original rows and use different datasets and timing contracts.
Their results cannot be substituted into that table. Future comparisons must
continue to align dataset, time window, matching semantics, resource envelope,
cache conditions and outputs, while recording indexing/mapping assumptions and
preparation/storage costs.

## Remaining qualification limits

- Derived ECSpect timestamp projections and explicit logical rule clocks do not
  receive the new native source-window specialization.
- The main fixture is unpartitioned. A finite day-partition probe does not qualify
  arbitrary transforms, partition evolution, deletes, external writers or swarm.
- Local object storage and warmups do not reproduce remote-S3 or cold-cache costs.
- The small boundary inventory uses integral-second stored values. The combined
  catalog below adds fractional stored timestamps and boundaries; it does not
  qualify every clock representation or cast.
- All matching events in the mixed performance fixture also occur in the hot
  overlap. A cold-only matching event in that mixed control remains to be added;
  cold-only queries are measured separately.
- General persistent incremental state, external lake indexes and automatic
  production layout installation are not established capabilities of this change.

## Qualified broad-scan layout

The matched fixture has an explicit `time256k` profile: **four files ordered by
timestamp then ID**, ZSTD and dictionary encoding, with a 262,144-row group
target. Its one million events occupy four actual 250,000-row groups. The
baseline remains available as sixteen ID-ordered files with 8,192-row groups.
The generator preserves every logical field, including timestamps and nulls;
each snapshot is checked before fresh converter SQL is compiled for its binding.

Two fresh sessions compare the fixed baseline, two clustered group sizes and a
single-file clustered control. Each workload has two warmups and seven rotating
samples. Every detection count and complete correlation tuple passes its oracle;
full detection IDs and native timestamp controls are checked separately. These
are query HTTP/JSON medians on local S3 with the same 4 GiB/two-CPU engine,
two-thread/1 GiB query cap and disabled filesystem cache as the matched comparison.

| Workload | Baseline, ms A / B | `time256k`, ms A / B |
|---|---:|---:|
| Substring count | 110.00 / 92.33 | 60.64 / 49.76 |
| Event count | 158.71 / 158.51 | 90.99 / 98.55 |
| Distinct, exact | 211.94 / 189.26 | 112.30 / 105.41 |
| Distinct, approx | 211.34 / 208.44 | 101.75 / 127.40 |

The reductions are **38–52%** across these paired measurements. All files are
still read for broad scans: this gain is not time pruning. Files fall from
16 to 4, row groups from 128 to 4, and stored Parquet data from **2.96 to 1.86 MB**.
The four-file access path uses four GETs and four HEADs instead of sixteen of
each. Fewer groups, compact encoding and fewer object requests reduce actual
work; overlapping timers do not provide an additive decomposition of the gain.
Median per-query peak memory rises from approximately **9–11 MB to 18–25 MB**;
the query cap remains 1 GiB. Preparation and storage costs are retained separately
from query timing.

The laboratory also covers one/4/16/64-file layouts, larger groups, small pages,
Snappy, dictionary-off encoding and reader settings. A single large file does
not consistently beat four clustered files. Codec/dictionary changes, PREWHERE
disabling, block sizing, range/prefetch options and fixed footer reads do not
establish a general replacement for reader defaults. The 64 KiB footer candidate
is compared directly with the original baseline and the same clustered layout
without that setting; its detection gain does not repeat in both sessions.
Keep defaults in the matched comparison.

This is a **scoped physical profile**, not a new RSigma SQL algorithm or a
universal production file size. The repeated fixture is unusually compressible;
point-ID access, wide payloads, disordered arrivals, selective windows and
compaction/write costs can favor different layouts. The native ECSpect clustering
API is qualified separately and is not silently reconfigured by this harness.
The default laboratory profile remains `baseline`; reproduce the selected
comparison explicitly with `--layout time256k`.

### Byte cache and reader-index boundaries

A separate paired control on the four-file clustered layout with a **65,536-row
group target** uses a bounded 256 MiB filesystem cache. Warm-cache median gains range from
**4% to 27%** across workloads/sessions. Verified warm reads have cached bytes,
zero source bytes and zero GETs, but still four HEADs. Cold reads must fill from
source; cache-off samples must bypass cache buffers. Full matching IDs and the
append-only old/new/old snapshot check also pass. These gains are not combined
with the larger-group profile or inserted into the README comparison.

Metadata and OS caches may remain warm in the cold byte-cache control. This
does not qualify remote-S3 latency, arbitrary cache capacity, mutable objects,
retention, deletes or authorization changes. The remaining HEAD and index-reader
questions are recorded in [antalya-question.md](antalya-question.md).

The 16 KiB-page profile has verified column and offset indexes, but the selective
ID control shows no independent reduction in groups, decoding tasks or S3 bytes
when toggling their reader settings. Native-written Bloom presence/absence is
also verified from footers. Numeric, typed numeric and string equality controls
read the same fifteen groups through Iceberg and direct Parquet with Bloom
pruning on and off; one group is excluded by ordinary bounds. The absent key
does not obtain further exclusions. The extended Bloom file costs **16.27 MB
versus 10.27 MB** without filters. No Bloom or page-index speedup is promoted from
these controls; the concrete compatibility questions remain with Antalya.

## Combined million-event catalog

The combined profile measures **1,048,576 stored events in 16 files**, a fixed
64-rule detection catalog, two tenants (7:1), fractional timestamps and complete
original payloads. Rules include overlapping and empty matches, substring and
regex predicates, and four dense predicates. Every grouping must execute every
rule exactly once, including the empty rule. This is a larger synthetic
qualification, not a replay of the original event corpus.

Both starting and optimized routes use native time bounds and valid file
statistics. The changes below isolate layout, groups of 16, explicit metadata
read pins and then concurrent requests. Each request retains a fresh host
catalogue observation and a schema or physical-source check. SQL is exported
directly for the admitted relation, without query-text substitution.

Two fresh sequential sessions use byte-identical flat PyArrow 20 files, local S3
and Antalya 26.6.8.20004 at **4 GiB / two CPUs**. Data queries keep the runner's
512 MiB/two-thread/30-second limits; source checks keep 64 MiB/one thread/one second
and 65 result rows. The 8,192-event window produces **62,651 rule/event matches**
from 7,168 tenant-A events. The boundary window spans two clustered files and
produces **3,937 matches**; its fractional endpoints exclude the first occupied
second's event and include the last one's. Both are selective windows, not full
scans of all stored events.

Whole-catalog client median **seconds, sessions A / B**, including source checks,
queueing, SELECT HTTP/JSON decoding and rule dispatch:

| Route | 8,192-event window | Boundary window |
|---|---:|---:|
| Interleaved, individual, concurrency 1 | 36.07 / 25.94 | 28.17 / 23.40 |
| Clustered, individual, concurrency 1 | 18.07 / 12.93 | 13.15 / 8.97 |
| Clustered, batches of 16, concurrency 1 | 4.86 / 2.91 | 2.29 / 1.57 |
| Read pins, batches of 16, concurrency 1 | 4.45 / 2.87 | 2.25 / 1.48 |
| Read pins, batches of 16, concurrency 2 | 4.33 / 2.42 | 1.44 / 0.87 |
| Read pins, batches of 16, concurrency 4 | **3.31 / 1.55** | **1.14 / 0.87** |

Each route has two warmups and five rotating measured samples per session and
window. All **168 full-catalog executions** pass the independent output oracle
and query-counter gates: 120 measured executions and 48 warmups. Per-request
service and queue times, SQL/settings, file hashes, raw samples, preparation costs
and cleanup receipts remain in ignored local evidence.

For the 8,192-event window, median physical work across the whole catalog is:

| Route | File reads | Row-group reads | S3 requests, A / B | Catalogue calls, host + engine |
|---|---:|---:|---:|---:|
| Interleaved individual | 896 | 896 | 2,948 / 2,944 | 192 |
| Clustered individual | 64 | 128 | 448 / 448 | 192 |
| Clustered batches of 16 | 4 | 8 | 28 / 28 | 12 |
| Pinned batches, any tested concurrency | 4 | 8 | 12 / 12 | 4 |

These are repeated reads across queries, not counts of unique source files. S3
totals include guard and SELECT activity. The four retained catalogue calls in
the pinned route are fresh host checks; engine catalogue calls are zero. The
interleaved layout also groups tenant/equality values by ID modulo, allowing two
tenant-B-only files to be excluded; this measures the complete layout change,
not timestamp ordering alone. All 16 paths, record counts and exact timestamp/null
metrics are verified against the generated files before timing.

The main gain is eliminating repeated scans. Read pins reduce metadata work but
provide only a small additional median latency gain in several series; their
earlier tiny-fixture speedup does not multiply through the full catalog. Four
concurrent batches help the larger output window, while the boundary medians in
session B are effectively equal at concurrency two and four. No global concurrency
or read-pin default is changed from these measurements.

The active-window batched responses contain about **28.17 MB of decoded SELECT
JSON**. Median per-query peak memory is about **56.4 MB** on the pinned route,
versus 18.1 MB for clustered individual queries; these are per-query peaks, not
total process memory at concurrency four. Guard memory and logical read bytes
are recorded separately. Avoid interpreting summed concurrent server times as
elapsed wall time.

The host is shared and unpinned: sampled CPU PSI `avg10` spans **25.65–73.32%** in
A and **5.78–56.41%** in B. Active-window concurrency-four sample maxima are
**4.29 / 2.67 s**, compared with medians of 3.31 / 1.55 s. With five samples,
nearest-rank p95 is the maximum, not a production tail estimate. Timings establish
this fixture's behavior, not a dedicated-host latency guarantee.

Preparation, oracle normalization/checks, Rust Arrow admission/completion,
correlations, triage, alert-envelope serialization and delivery to PostgreSQL or
Elasticsearch are outside these clocks. The native nested ECSpect writer remains
separately qualified; this combined profile uses flat PyArrow statistics/layout.
This is not a new Elasticsearch comparison or end-to-end pipeline throughput
claim. See the [reproduction command](experimental/sql-performance/README.md#combined-optimizations-and-concurrent-rule-execution).

## Window and layout qualification

Two fresh 4 GiB/two-CPU sessions check the current runner-generated detection
query on 262,144 events,
four source files and complete payload output: a 512-event selective window
(eight matches), a 65,536-event window (1,024 matches), and an empty window.
Statistics are inspected before querying; counters determine actual elimination.
With PyArrow 20 and complete zero-null metrics, clustering the same events by the
scan timestamp allows three files to be excluded and reduces the selective read
from four row groups / 13.10 MB to one row group / 3.29 MB. An empty window
excludes all four files and reads about 2.2 KB of metadata. Selective median
latency falls from 136.79 / 175.89 ms to 92.23 / 116.20 ms. The broad window does
not show a consistent latency gain, despite fewer bytes: 353.41 / 400.49 ms
interleaved versus 343.85 / 432.96 ms clustered.

The raw ClickHouse-writer control has timestamp bounds but lacks explicit
zero-null counts: it excludes no files, prunes 31 of 32 row groups and still reads
6.76 MB for the selective window. Its empty window reads about 4.20 MB despite
reading no row groups. This control must not be confused with an already qualified
producer supplying the complete statistics contract.

The day-partition route rewrites the data into seven smaller files and reads
about 0.28 MB for the selective window. Its observed exclusions are reported as
min/max pruning, with a zero partition-pruning counter. This measures a combined
rewrite/layout change, not an isolated partition switch. For selective windows, target timestamp clustering and
require complete file metrics; choose partition/file sizes for
the actual window distribution. No global partition or reader-knob default is
promoted from these local-S3 diagnostics. Setup, file rewriting and durable
publication are outside query timings; all returned payload rows are verified.

## Full runner costs and bounded aggregation

Prepared source queries use a single `groupUniqArray(2)` state to select an exact
canonical row and reject a second value for the same event identity, when all
canonical fields are flat discrete scalars. All canonical fields participate,
including fields unused by the rules. Tenant and scan bounds are unchanged;
rule predicates cannot hide conflicting or empty identities. Float/NaN, arrays,
documents and projected schemas retain `any` plus `uniqExact` validation.

External aggregation starts at 256 MiB under the unchanged 512 MiB query cap;
a lower engine-relative threshold still applies. This explicit query policy
overrides lower absolute profile defaults: a 128 MiB default becomes 256 MiB,
while a server MAX constraint of 128 MiB refuses the request. These behaviours
are checked on the pinned engine. The separate spill diagnostic observed peaks
of 203.4 MiB at 128 MiB versus 330.8 MiB at 256 MiB; deployments with stricter
profiles must account for this compatibility requirement. The runner does not
silently discover or relax server constraints. This leaves headroom for merge
and output but is not a process-RSS or arbitrary-workload guarantee. The owned
4 GiB/two-CPU fixture qualifies one and two simultaneous queries. Larger source
windows, wider canonical rows and production concurrency need separate capacity
checks. The engine-relative default alone exceeded the query cap before spilling.

Evidence encoding coalesces serde writes in an 8 KiB buffer before SHA-256 and
staging. Complete canonical bytes, digest, the 64 MiB output limit, typed I/O
errors and partial-output discard remain unchanged. It neither flushes the
caller's writer nor retries a failed write during destruction. A reversed-order
release microbenchmark repeats the byte/digest checks: a 32-contribution manifest
falls from 32.39 to 8.59 µs (73.5% less time); 4,096 contributions fall from 3.62
to 1.11 ms. Full-runner encoding includes additional envelope work and host
contention; these isolated savings must not be applied to the whole query.

On the million-event full-runner qualification, the Iceberg data SELECT falls
from 5.67 / 6.56 to 3.02 / 3.39 s across two sessions, with 47–49% less data-query
CPU and identical complete results. The main remaining wall-time cost is terminal
proof publication, not Parquet decoding. See the [phase measurements and logging
diagnostic](docs/performance.md#automatic-correlation-scans-with-complete-evidence).

The tempting `singleValueOrNull` alternative is excluded: on the pinned engine,
forced external aggregation changes valid single-value groups into NULL results.
See [the engine reproduction](antalya-question.md#6-exact-single-value-state-after-external-aggregation).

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
