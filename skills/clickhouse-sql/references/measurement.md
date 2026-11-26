# Measurement and runtime

## Identify the operating regime before blaming SQL

Record image/build, query settings, CPU quota/affinity, service memory, query
memory, Elasticsearch heap when applicable, parts/merges and cache policy.
Equal resource limits can activate different internal behavior.

A combination of high system CPU, many minor page faults and little disk-read
time calls for allocator/page-reclamation diagnostics. Inspect startup logs,
`system.jemalloc_stats` when available, RSS/cgroup usage and actual arena decay.
Minor faults do not imply disk IO. JIT being enabled does not establish that
compilation caused the overhead.

On the qualified Antalya 26.6.8.20004 image, a 1.5 GiB service envelope activated
`dirty_decay_ms=0`, whereas a 4 GiB control retained delayed decay. Actual arena
decay can therefore differ from the configured 5,000 ms default. Immediate
reclamation was a major measured cost on this build.
Check the running engine instead of assuming this threshold or policy is universal.
The [upstream memory worker](https://github.com/ClickHouse/ClickHouse/blob/master/src/Common/MemoryWorker.cpp)
and [jemalloc decay semantics](https://jemalloc.net/jemalloc.3.html#opt.dirty_decay_ms)
explain the mechanisms; pinned runtime evidence establishes applicability.

For a causal probe, preserve SQL, data and query caps while varying the service
memory envelope; then restore immediate decay at the larger envelope as a separate
control if supported. Compare faults, system CPU and memory, not just elapsed time.
Do not silently disable memory safeguards or prescribe 4 GiB as universal sizing.
When changing the comparison envelope, rerun both engines and disclose heap changes.

## Separate clocks and work

Use client wall time for the real request/decoding boundary and query-log counters
for server behavior. Capture `query_duration_ms`, `read_rows`, `read_bytes`,
`memory_usage` and relevant `ProfileEvents`, tied to an explicit query ID/comment.
CPU and processor intervals overlap across threads; their sum is not server wall
time. Logical read bytes are not necessarily physical disk bytes. See
[system.query_log](https://clickhouse.com/docs/reference/system-tables/query_log).

Inspect plans outside timed samples. Keep conversion, ingestion/preparation,
execution, transfer, triage and destination delivery separate before reporting a
complete end-to-end result. pySigma conversion time is not Elasticsearch execution
time. Distinguish Elasticsearch ES|QL and Lucene routes, keyword versus wildcard
mappings, and count-only versus full-result queries.

## Reproducible comparisons

Use identical logical inputs and an independent result oracle. Confirm occurrence
identities on controls; count equality alone can conceal different matches. Gate
all warmups and measured samples. Exclude partial results, conversion refusals and
semantic mismatches instead of assigning them execution times.

Rotate paired query order, warm each admitted route, repeat on fresh services and
record host contention. State which query/result/condition/filesystem caches are
disabled and which mark/index/OS caches may remain warm. Record merges, storage and
preparation costs. A p95 calculated from seven samples is effectively a maximum,
not a reliable production tail estimate.

Treat a native handwritten query as a diagnostic lower-cost witness only for its
proved profile. It may omit required timestamp bounds, drift guards, deduplication
or replay behavior. Measure expression ablations without assuming their gains add
or that the entire generated/native gap is removable.

Keep a small-memory profile when it is a real deployment requirement, but label it
as such. Avoid universal engine rankings from one fixture or a shared laptop host.
