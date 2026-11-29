# Execution issues and qualification limits

These entries track supported recovery paths, preserved failure witnesses and
remaining deployment and provider limits. See the [test completeness matrix](test-completeness.md)
for the qualification scope and commands. Keep logs and execution reports under
ignored `local/`.

## CORPUS-MV-001: materialized ingestion memory limits

**Component:** the supplied 263-rule materialized-view alternatives.

At a 1 GiB query memory limit, the synthetic corpus exceeded memory while
constructing the MV's per-rule arrays with 100,000-row insertion settings.
Enforcing that block limit strictly did not make the insertion fit. Query-only
evaluation of the same population passed; it does not qualify MV ingestion.

The [corpus qualifier](deployment-qualification.md#synthetic-recreation-of-historical-scenarios)
uses strict 32,768-row blocks by default and exposes `--insert-block-rows`.
Its 303,000-row regression covers the previously failing ingestion path without
raising memory limits or removing rules. The full 4M bundled-MV run also retained
all 6,561,060 expected alerts with exact occurrence attribution and rule versions.

The 263 individual MVs exceeded the same memory cap during a single 4M-row
insertion, even with strict 32,768-row blocks. Disabling insertion squashing,
lowering the MV-specific threshold, and disabling parallel input parsing did not
establish a successful single-request profile.

Splitting the same byte-identical input into forty 100,000-row insertion requests
passed the full occurrence oracle with all 263 MVs and the same resource limits.
All 6,561,060 expected streaming alerts retained the correct rule versions and
attribution; the full and scheduled query checks also passed. The qualifier now
defaults to these request boundaries, independently of its 32,768-row block cap.
Use `--insert-batch-rows=0` to retain the single-request failure witness.

A diagnostic readback after the failed insertion found committed source rows
and alerts from only some rules. A memory refusal does not roll back the whole
insertion. Recovery must reconcile occurrence and rule identities against the
retained input before claiming complete evaluation; source or alert totals alone
cannot establish it.

These are fixture resource profiles, not universal batch sizes or throughput
results. Other payloads, rule sets and concurrent work require their own memory
and ingestion qualification.

## RSIGMA-WINDOW-001: late-event qualification boundary

**Component:** the pinned daemon's sliding correlation state.

The daemon uses a monotone event-time watermark, rejects expired late input from
correlation state, and retains the watermark in snapshot schema 8. Filtered,
rejected and unrouted events do not advance it. Signed-clock and restart tests
cover these rules; general arrival-order parity with scheduled SQL is unqualified.

Reproduce with `tests/pipeline-comparison/window_cases.py`, case
`late-outside-window`: deliver times `10, 0, 11` for a five-second count rule.
Both paths must select `(10,11)` without rewriting evidence timestamps.
`--literal-windows` retains the missing SQL evaluation of time 0. Default mode
preserves that witness, then verifies read-only recovery over the frozen inventory
at `0,10,11`. The finite reconstruction accounts for each delivered occurrence
and its original timestamp, including duplicates. The continuous-host fixture
also cuts over between two frozen sources of the same rule revision and recovers
an overlapping threshold after cold reopen. Both receipts retain the exact
original contributor identities. See the
[event-time replay contract](execution-contract.md#scheduled-event-time-replay).

## PIPELINE-COVERAGE-001: gaps between periodic evaluation windows

**Component:** the comparison fixture's literal periodic schedule.

An occurrence can arrive after one query and expire before the next. Six of the
eighteen periodic cases expose this gap: count and ordered correlation with
nominal, late and restart delivery. Correct alert outputs do not establish that
all inputs were evaluated.

Run `tests/pipeline-comparison/run.py --literal-periodic` with the required binary
and output arguments. In `coverage.json` and `replay.json`, ordinal 2 is missing
for nominal/restart delivery and ordinal 0 for late delivery. These cases must
retain `all_data_processed=false`.

Default mode retains `initial-coverage.json` and `initial-replay.json`, then
verifies missing reads against complete immutable source identities, physical
multiplicities and independent expected outputs. For continuous publication the
host binds the original installation before scheduling. After quiescence a
source-only handover can correct a committed interval with rule-derived history
and a new frozen snapshot. Immutable destination reconciliation reuses prior
event payloads and publishes newly admitted occurrences. A correction preserves
the forward cursor. This finite recovery requires retained immutable source bytes,
current authorization and an explicit late-arrival policy. See
[fixture proof limits](completeness.md#fixture-proof-limits).

## NORMALIZR-INPUT-001: decode failures withhold valid neighboring records

**Component:** the Normalizr input adapter, before Detectr projection.

A decoded record can be `accepted`, `rejected` or `unsupported`. Rejected and
unsupported records retain diagnostics; accepted neighbors can still be published.
Detectr's normal projection path receives only accepted records.

A decoding error has a wider effect. With the envelope/NDJSON adapter, malformed
JSON or a different envelope shape fails the entire object's normalization, even
when valid records precede and follow it. The raw input remains archived and
verifiable, but no normalized publication is committed for that object. A separate
valid object can subsequently be normalized in the same output directory; this
does not establish that a deployed scheduler will continue past the failed work.

Raw retention proves recoverability, not detection coverage. Do not count these
records as evaluated or interpret absent alerts as a negative detection result.
The normalization route has no automatic raw-text fallback. Per-record error
isolation, raw-text detection and deployed continuation after a decoding failure
remain open.
Keep object-level failure distinct from per-record outcomes when decoding cannot
establish the occurrence inventory. See [completeness accounting](completeness.md)
and the [fresh Scenar qualification scope](test-completeness.md#fresh-scenar-chain).

Valid JSON can instead use Pipelinr's explicitly admitted
[original-stream route](https://github.com/f1b0-gh/pipelinr/blob/main/examples/deployment/original-stream.yaml).
Its original-JSON contract maps source fields directly to the native detector;
Normalizr is not required. The retained CLI check evaluates a positive and a
negative command in a shape the Windows adapter refuses, and replays the original
receipt after the caller's input files are removed. Malformed JSON and field types
incompatible with the admitted contract remain refusals. Select this route and its
rules explicitly: it is neither an automatic retry after normalization failure nor
proof that normalized-field rules cover an arbitrary input format.

## LO-PROMISE-SHUTDOWN-001: graceful shutdown deadline

**Component:** the explicitly supplied `lo-promise-server` and its workflow storage adapter.

A final memtable flush can wait for L0 capacity. The LO SlateDB adapter
selects a final WAL flush. Its full-L0 recovery test verifies retained and
updated values and a deletion after reopen. The local RustFS campaign exercised
the corrected standalone server and passed the original five-second process-exit
gate. Other provider work can still exceed the shared shutdown budget.

Run the [RustFS recovery campaign](../experimental/promise-recovery/README.md)
with explicit Promise and RSigma executables. Retain the executable hashes,
report, server and worker logs, and completion receipts. Keep the five-second
process-exit check enabled. Account for each completed S3 effect and resolved
task even if shutdown prevents the campaign from completing.

## LO-CLOSE-ERROR-001: remaining cleanup error reporting limits

**Component:** Promise workflow and authorization storage, including provider cleanup.

`Service::close_detailed` retains workflow backend, admission and reply-channel
causes. Dropping the last sender drains the queue and attempts the same detailed
close. A host that takes `Service::take_cleanup_observer` receives an unclaimed
native result if the explicit caller disappears or every sender drops.
Unclaimed failures also emit a diagnostic. The optional GNAP authorizer exposes
the replay store's native close error through `GnapAuthorizer::close_detailed`.
Legacy close methods and custom adapters using the default retain their
compatibility error types.

A returned workflow close error still permits the optional authorizer to close
within the shared deadline. The launcher retains the shutdown trigger, observed
phase results and the phase pending at timeout. A lost actor reply or an
unfinished phase leaves the corresponding completion uncertain. The S3
campaign uses explicit workflow shutdown with authentication disabled.
Promise's configured replay-store and actor-close tests exercise the other
paths separately.

SlateDB 0.18.1 can log a WAL writer cleanup failure while its public close
returns success. The [standalone provider witness](../experimental/promise-recovery/README.md#slatedb-writer-cleanup-witness)
injects `WalError::Fenced` during writer cleanup and observes both results.
The Promise adapter can retain only the errors its provider returns.

## BENCHMARK-JSON-001: full-population verification memory limit

**Component:** the original native-JSON and hybrid layout qualifications on Antalya
26.6.8.20004.

After inserting 50M rows, both exhaustive identity/field/decision queries exceed
the 1 GiB memory cap. This happens with both the original `ReadPoolInOrder`
plan and the pooled `ReadPool`/`Thread` plan. Insertion completion does not
establish that every stored event can be verified or evaluated; the detection
queries were not reached.

Setting `max_threads_min_free_memory_per_thread=536870912` after ingestion
selects two pooled readers in the small-process profile. Both layouts pass 101
and 1M rows with this setting, including hybrid shadow materialization, but both
still fail at 50M. Changing the reader alone is therefore insufficient. This
threshold uses available process memory and does not raise the query limit.
No workaround is qualified at 50M for these original JSON and hybrid layouts.

At the accepted 1M scale, compacting each target table before exhaustive
verification passes with the original 1 GiB thread threshold, 1 GiB query cap
and 1,536 MiB container limit. Both layouts preserve all identities, field values
and decisions; hybrid shadow materialization also passes. This establishes the
functional profile at 1M, not latency or a 50M workaround. See the
[qualification matrix](test-completeness.md).

## BENCHMARK-DDL-001: nullable text index in the original fixture

**Component:** the typed and hybrid table definitions in the original benchmark.

On Antalya 26.6.8.20004, both definitions are refused because `idx_file` places
`ngrambf_v1` directly on `Nullable(String)`. Omit that index and preserve the
nullable source field. Use a separate non-nullable lowercase column for the
qualified ASCII predicate. A 101-row check preserves the original schema types
and matching identities after materializing this column and its index on loaded
tables. The corrected typed layout also passes complete checks before and after
materialization at 50M rows. Ordinary merges run during that backfill, so its cost
is not isolated. Hybrid materialization passes at 1M after compaction, with exact
before/after field and decision checks. The latency comparison at the accepted
1M scale remains unqualified. See [shadow-column scope](optimizations.md#shadow-column-pruning).

## Qualification and accounting

Conflicting payloads/work identities, conditional-write collisions and missing
outputs referenced by resolved tasks are typed refusals. Deliberately injected
refusals are separate from unexpected defects. Report unexpected failures with
their stage, identity, cause, recovery decision and evidence reference under the
[execution contract](execution-contract.md).
