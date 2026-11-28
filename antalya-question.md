# Questions for Antalya: Iceberg reads and aggregation

We use Antalya `26.6.8.20004`, source
[`bc7f520bc366fac69d3ff7323fecc35197a9b2c6`](https://github.com/Altinity/ClickHouse/tree/bc7f520bc366fac69d3ff7323fecc35197a9b2c6),
image `altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf`.
Our target is repeated Sigma detection and correlation over retained Iceberg
snapshots. We preserve complete findings, source identity and snapshot validation.
We want to use the supported engine, without maintaining an Antalya fork.

## 1. Repeated REST catalogue resolution

**Observed:** a five-second metadata TTL still produces one REST table-metadata
request per query in our DataLakeCatalog fixture. Old/new/old snapshot selection
is correct. After removing the catalogue entry, both cached and fresh reads
refuse with `UNKNOWN_TABLE` (code 60). This is a removal control, not a complete
authorization test.

The qualified explicit `IcebergS3` read binding with `iceberg_metadata_file_path` reads
the same snapshot and prunes the same three of four data files with zero engine
REST metadata requests. That bypass also bypasses the catalogue's per-read
lookup; our host must continue fresh authenticated source checks, retain the
metadata object and enforce access to the physical binding.

The build also refuses `ALTER TABLE ... MODIFY SETTING` on `IcebergS3` with
HTTP 501, code 48 (`NOT_IMPLEMENTED`). Our binding therefore uses an immutable
physical table identity. Replacing the table is a separate event to detect.
`CREATE TABLE ... AS` with copied column declarations refuses the existing
Iceberg path with code 57 (`TABLE_ALREADY_EXISTS`). That statement is different
from our generated schema-inference DDL; the refusal alone is not evidence of a
concurrent-read-binding restriction. Two aliases using our actual no-column DDL
coexist with independent old/new snapshots and exact old/new/old results. Dropping
the newer alias preserves the older result and all checked source-object hashes.

**Questions:**

- Is there a supported DataLakeCatalog path to reuse an already verified
  metadata location for several queries on one retained snapshot?
- Which cache/TTL setting controls the observed REST request? Is a request still
  required when the metadata cache hits, and is this intentional for authority?
- Is an immutable `IcebergS3` read table with an explicit metadata path and
  `iceberg_snapshot_id` a supported alternative? Are there version-hint, metadata
  refresh, schema inference or named-collection pitfalls we should account for?
- Which DDL forms infer an existing Iceberg schema, and which try to create an
  underlying Iceberg table when column declarations are supplied? What is the
  supported strictly read-only binding contract for independently pinned aliases?
- What are the supported quiescent rotation and `DROP TABLE` semantics for these
  read bindings? Which operations/settings can delete Iceberg source objects?
- How should a host retain a selected metadata JSON object alongside a snapshot
  tag? Can an original read binding remain supported after that pointer ages out
  of `metadata-log`, and what independent validation should replace that history
  check? Our current pin conservatively refuses when the pointer disappears.
- What are the guarantees when a metadata object disappears after schema
  inference or is cached? We need reproducible data or a refusal, never an
  implicit switch to another snapshot.

## 2. Manifest-list partition summaries

**Observed:** our real Avro diagnostic has four data manifests. Their partition
summaries can conservatively exclude two for the test window, but the measured
reader opens all four. Data-file min/max pruning later in the scan does work.
The pinned `ManifestFileCacheKey` does not retain partition summaries, and
`SingleThreadIcebergKeysIterator::next()` opens each matching-content manifest
before applying its file-level predicate. This is evidence about this build,
not a claim that all current Antalya versions behave identically.

**Questions:**

- Does another supported reader path or newer build prune manifest files using
  `partitions` bounds from the manifest list before opening them?
- If not, is this planned, and would you accept a focused upstream contribution?
- Which counters should distinguish considered, opened and summary-pruned
  manifests, including cache hits?
- What snapshot/schema/spec binding should an implementation reuse for identity,
  hour and day transforms? We require conservative behavior for NULL or absent
  summaries, unsupported transforms, specification evolution and delete files.

The standalone helper in `experimental/iceberg-manifest-pruning/` is a semantic
probe only. It is not wired into Antalya and is not an engine performance fix.

## 3. Partition pruning versus file min/max counters

**Observed:** an hour-partition rewrite preserves complete pre-epoch results and
reduces narrow read volume, but exclusions appear as file min/max pruning while
the partition-pruned counter remains zero. The rewrite also changes file sizes
and count, so it does not isolate a partition-transform speedup.

**Questions:** does this counter behavior reflect the chosen filter expression,
the reader implementation, or overlapping pruning stages? What plan/counter
combination establishes that hour/day partition projection was actually used?

## 4. Nested statistics, pages and Bloom filters

**Observed:** actual corrected ECSpect Rust files retain nested integer bounds
through no-copy import. Narrow/crossing/broad windows read 1/2/4 of four files,
with identical complete logical rows. We deliberately omit repeated, floating
and decimal statistics pending qualification. UTF-8 statistics are omitted for
any physical column containing a value over 64 bytes in the batch.

**Questions:** which nested-leaf, logical-type and field-ID combinations are
supported for Iceberg bounds and Parquet page/Bloom pruning on this build? Which
settings and counters demonstrate page or Bloom exclusion independently of
row-group pruning? Are there known predicate forms that prevent these paths?

The native-writer control now checks actual Bloom bytes in every predicate-column
chunk, with an independently verified no-Bloom file. One million unique even keys
are spread across sixteen groups; key 42 is present and odd key 43 is absent but
inside the bounds. Numeric, explicitly typed `Int64` and fixed-width string
equalities return the exact expected identities. With page filtering disabled,
both Iceberg and direct S3/Parquet reads still read **15 groups and prune one**
with Bloom pruning on or off. The same absence of additional group pruning
appears in two fresh numeric-control sessions. The extended file grows from
about **10.27 MB without filters to 16.27 MB with filters**, without demonstrated
Bloom exclusions. These results concern this writer/build/predicate cohort;
they do not prove all Bloom implementations are ineffective.

Is this an unsupported predicate/type path, a writer/reader compatibility issue,
or an incomplete native-reader path? Which supported configuration should cause
these verified filters to reject the absent key's groups? The native writer's
required scalar chunks also omit explicit zero null counts; can that affect
Bloom eligibility even when ordinary min/max exclusion works? The reproduction uses
`run_iceberg_tuning.py --layouts pages16k --selective --bloom` and retains
footers, exact SQL, plans and query counters. A separate 16 KiB-page-size control
verifies column/offset indexes but observes the same groups, decoding tasks and
S3 bytes with page/offset filtering on and off; independent page benefit remains
unestablished.

## 5. Small-file setup and filesystem-cache HEAD requests

**Observed:** the million-event broad-scan fixture reads sixteen files with
**16 GETs and 16 HEADs** per explicit-metadata query. A four-file clustered
layout reads **4 GETs and 4 HEADs**. Warm filesystem-cache controls have positive
cached-byte counters, zero source-read bytes and zero GETs, but retain four HEADs.
The manifests already contain the data-file sizes. These are local-S3 observations
on the pinned build; overlapping IO timers are not a wall-time decomposition.

**Questions:**

- Can the Iceberg reader use the manifest's immutable file-size information to
  avoid per-file HEAD requests, or are these required for ETag/cache validation?
- Is there a supported cache contract for immutable, retained Iceberg objects
  that reduces this work without weakening snapshot, object-version or access
  checks? Which settings and counters establish that contract?
- Which counters distinguish page-index reads, page exclusions and Bloom-filter
  exclusions from ordinary row-group min/max pruning on this build?

## 6. Exact single-value state after external aggregation

**Observed:** the following returns `100000` on the pinned image, although each
group contains exactly one non-null tuple. Changing only
`max_bytes_before_external_group_by` to `0` returns the expected `0`.

```sql
SELECT countIf(isNull(v))
FROM (
    SELECT singleValueOrNull(
        tuple(toNullable(toString(number)), toNullable(toInt64(number)))
    ) AS v
    FROM numbers(100000)
    GROUP BY number
)
SETTINGS max_threads = 2, max_memory_usage = 536870912,
    group_by_two_level_threshold = 1000, max_block_size = 8192,
    max_bytes_before_external_group_by = 1048576,
    max_bytes_ratio_before_external_group_by = 0;
```

Is this an aggregate-state serialization/merge defect, and is there a supported
fix or version? We do not use this function for canonical identity validation:
the result would incorrectly reject valid events after a spill.

## 7. Spill threshold versus the per-query memory ceiling

**Observed:** on the owned 4 GiB / two-CPU server, a million-event runner scan
with `max_memory_usage=536870912` and the engine's default external-aggregation
ratio (`0.5`, absolute threshold `0`) fails in `AggregatingTransform` at
512.33 MiB. Its failed-query counters contain no external-aggregation activity.

Does the relative threshold account for the query ceiling on this build, or only
available server memory? Which absolute threshold and merge headroom do you
recommend for a 512 MiB query budget, including concurrent queries?

## 8. Response completion versus query-log publication

**Observed:** the release/full-Arrow runner at 4 GiB/two CPUs spends about 3.0 s
from dispatch through Iceberg response completion (including server execution),
followed by 7.7 s obtaining its identity-bound
terminal proof. Hot MergeTree has the same roughly 7.6 s proof wait. The fixture's
`query_log.flush_interval_milliseconds` is 7500. The client's targeted
`SYSTEM FLUSH LOGS query_log` succeeds before repeated empty terminal polls;
small standalone HTTP SELECT/targeted-flush controls make `QueryFinish` visible
in all three trials. This is not a general syntax or permission failure.

Could response EOF precede enqueueing `QueryFinish`, so a single immediate flush
misses the record? Which supported publication or bounded re-flush policy avoids
waiting a full interval while preserving both `QueryStart` and `QueryFinish`,
query ID, nonce and principal checks? Does that policy differ for Arrow streaming?
The client also exposes `ObserveFirst` (observe once, then flush if needed),
but it has not been qualified here as a remedy for this timing-sensitive case.
With one client in two fresh services, publishing the log every second reduced
median direct-Iceberg proof time from 7.65 to 0.61 seconds. Combined new-part
and merge output increased by 16% per request across the tested workloads.
[Paired results and deployment scope](docs/performance.md#time-to-confirmed-completion)

## 9. Iceberg equality deletes and automatic PREWHERE

On Antalya 26.6.8.20004 a seven-row Iceberg v2 table has two rows with
`Signed < 0`. Both clocks are Unix microsecond 1,000,000. An equality delete
removes one of these rows. On that snapshot this query should return
`(1000000, 1)`.

```sql
SELECT toUnixTimestamp64Micro(`@timestamp`) AS t, count()
FROM events
WHERE Signed < 0 AND t <= 1000000
GROUP BY t
```

The default query fails in `ReadFromObjectStorage` with code 10,
`NOT_FOUND_COLUMN_IN_BLOCK`, for the timestamp expression. Adding
`SETTINGS optimize_move_to_prewhere=0` returns the expected group. Reading the
surviving ID also succeeds. Is there a narrower supported setting or an engine
build that fixes automatic PREWHERE on these snapshots?

## 10. Which row-read limits are enforced by the direct Iceberg reader?

A four-file, 131,072-row Iceberg v2 snapshot returned all 2,048 matching events
as bucket counts with `max_rows_to_read=32` and `read_overflow_mode=throw`.
This happened with automatic PREWHERE both enabled and disabled. The
corresponding `query_log.read_rows` values were 2,048 and 131,072. A MergeTree
positive control on the same engine with the same limit returned code 158
(`TOO_MANY_ROWS`). Which read-limit settings and accounting points apply
to `IcebergS3` on this build?

## Reproduction and scope

See [the optimization inventory](iceberg-optim.md) and the owned laboratory in
[`experimental/sql-performance/`](experimental/sql-performance/README.md).
`run_producer_statistics.py` imports four actual Rust writer files and checks
complete rows plus physical counters. `run_iceberg_p0.py` covers the layout,
catalogue and manifest diagnostics; use its documented arguments and pinned
service images. Reports are stored under ignored `local/`.

These access-path and aggregation diagnostics establish neither a production
latency SLO nor a new Elasticsearch comparison. Before recommending an upgrade
or setting change, we need the matching version, required settings, full-output
and refusal checks, and object-store/catalogue request counters.
