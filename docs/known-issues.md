# Execution issues and qualification limits

These are known failure modes and recovery boundaries for the named fixtures
and versions. For commands and service requirements, see the
[test completeness index](test-completeness.md).

## CORPUS-MV-001: materialized ingestion memory limits

The synthetic corpus has 263 streaming rules. Building the bundled
materialized view's attribution arrays can exceed the 1 GiB query cap on
100,000-row insert blocks. For individual MVs a single 4M-row request can
exceed the same cap even with strict 32,768-row blocks. A failed insert can
leave source rows and alerts committed for only some rules.

The qualifier defaults to `--insert-block-rows 32768` and
`--insert-batch-rows 100000`. Set `--insert-batch-rows 0` for the single-request
control. These settings qualify the fixture's payload and rules. After a
failure, reconcile source occurrences, rule versions and attribution. Replay
all 300 rules against the retained interval to repair missing streaming hits.
[Corpus installation and recovery](../scripts/clickhouse-corpus/README.md#installation-recovery-and-deduplication)

## RSIGMA-WINDOW-001: late-event qualification boundary

The pinned daemon maintains a monotone event-time watermark and rejects
expired late input from correlation state. Snapshot schema 8 retains the
watermark. Filtered, rejected and unrouted events do not advance it.

In the five-second `late-outside-window` fixture, deliveries at `10, 0, 11`
produce contributions at `10, 11`. The SQL checkpoint skips the expired input.
`--literal-windows` preserves that gap. Default mode verifies a read-only
recovery at `0, 10, 11` against the frozen inventory. This covers those
deliveries and their original timestamps. [Window fixture](../tests/pipeline-comparison/README.md#explicit-execution-profile-and-window-boundaries)

## PIPELINE-COVERAGE-001: gaps between periodic evaluation windows

An occurrence can arrive after one query and expire before the next. In literal
periodic mode six count/ordered-correlation cases have correct alert outputs
and one missing SQL evaluation each. Ordinal 2 is missing on nominal/restart
delivery and ordinal 0 on late delivery.

Run the comparison with `--literal-periodic` to retain
`all_data_processed=false`. The default controller saves the initial receipts,
then verifies missing reads against the frozen source and independent oracle.
Continuous publication additionally requires a host policy for late arrivals,
retention and correction of committed intervals. [Recovery proof](completeness.md#fixture-proof-limits)
and [scheduled replay](execution-contract.md#scheduled-event-time-replay)

## NORMALIZR-INPUT-001: decode failures withhold valid neighboring records

Normalizr can publish accepted records alongside individually rejected or
unsupported neighbors. With the envelope/NDJSON adapter, malformed JSON or an
incompatible envelope can instead prevent decoding the whole object. Preserve
the raw source and record an object-level failure. The missing occurrence
inventory cannot be reported as zero detections.

Pipelinr's explicitly selected original-JSON route maps compatible fields on
valid JSON directly to the native detector. It requires its own rule mappings
and admission. Malformed JSON and incompatible field types still fail.
Automatic raw-text fallback and deployed continuation past a decoding failure
are outside the fixture. [Original-stream field observations](../rsigma-data/README.md#original-stream-field-observations)
and [occurrence accounting](completeness.md)

## LO-PROMISE-SHUTDOWN-001: graceful shutdown deadline

A final memtable flush can wait for L0 capacity. The LO SlateDB adapter uses a
final WAL flush. The RustFS fixture checks completed S3 effects, resolved
tasks and a five-second exit deadline using explicit Promise and RSigma
executables. Provider work can exceed that shared deadline. Keep effect and
completion receipts even on timeout. [Recovery campaign](../experimental/promise-recovery/README.md)

## LO-CLOSE-ERROR-001: remaining cleanup error reporting limits

Promise's `Service::close_detailed` preserves backend, admission and
reply-channel failures. The final sender drop drains queued work and attempts
close. A host using `Service::take_cleanup_observer` can receive an unclaimed
result. The optional GNAP adapter exposes replay-store close errors through
`GnapAuthorizer::close_detailed`. The launcher records phase results and the
phase pending at timeout. A lost reply leaves completion uncertain.

SlateDB 0.18.1 can log `WalError::Fenced` during writer cleanup while returning
success from public close. The adapter can retain only errors returned by the
provider. [Provider witness](../experimental/promise-recovery/README.md#slatedb-writer-cleanup-witness)

## BENCHMARK-JSON-001: full-population verification memory limit

On Antalya 26.6.8.20004 the original native-JSON and hybrid layouts can ingest
50M rows but exceed the 1 GiB query cap during exhaustive identity, field and
decision verification. Both ordered and pooled readers reach that limit.
Setting `max_threads_min_free_memory_per_thread=536870912` permits two pooled
readers in the small-process profile and still fails at 50M.

At 1M rows, compacting the table before verification permits the exhaustive
checks, including hybrid shadow materialization, under the original 1 GiB
thread threshold, 1 GiB query cap and 1,536 MiB container limit.
[Storage fixture](deployment-qualification.md#representative-numeric-and-nested-storage)

## BENCHMARK-DDL-001: nullable text index in the original fixture

Antalya 26.6.8.20004 refuses `ngrambf_v1` directly on the original
`Nullable(String)` column in the typed and hybrid fixtures. Preserve the
nullable field and put the qualified ASCII predicate's index on a separate
non-nullable lowercase column. Verify matching identities before and after
materializing the column and index on loaded tables. Background merges affect
the measured backfill cost. [Shadow-column checks](optimizations.md#shadow-column-pruning)

## Qualification and accounting

Preserve stage, identity, cause, evidence and recovery decision for unexpected
failures. Record injected refusals separately, including conflicting immutable
identities, conditional-write collisions and missing outputs referenced by
resolved tasks. [Execution contract](execution-contract.md)
