# Open execution issues

These entries separate reproducible failures from unqualified deployment behavior.
Finite fixture success does not establish continuous production coverage. Keep
logs and execution reports under ignored `local/`.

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
at `0,10,11`. Recovery closes this fixture's evaluation gap; it does not establish
alert publication or an unbounded stream. See the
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
multiplicities and independent expected outputs. It neither repairs the literal
schedule nor publishes recovered alerts. Continuous coverage requires the host's
lateness/history policy and durable per-occurrence reconciliation. See
[fixture proof limits](completeness.md#fixture-proof-limits).

## LO-PROMISE-SHUTDOWN-001: graceful shutdown deadline

**Component:** the explicitly supplied `lo-promise-server` binary.

A final memtable flush can exceed the fixture's five-second shutdown deadline
while waiting for L0 capacity. The corrected LO SlateDB adapter uses a final WAL
flush; this repository does not replace the supplied binary. Other provider I/O
or cleanup may still exceed the deadline.

Reproduce with `experimental/promise-recovery/s3_compare.py` and retain the binary
hash, server/worker logs, report and completion receipts. Keep the exit check and
deadline enabled. Completed S3 effects remain accounted for when shutdown fails,
but the campaign is not globally complete.

## LO-CLOSE-ERROR-001: remaining cleanup error reporting limits

**Component:** LO cleanup outside the detailed workflow-service close path.

The detailed path retains admission, backend and reply-channel causes. Remaining
limits are compatibility close methods, custom backends using the default close,
optional GNAP-authorizer errors reduced to unavailable, actor cleanup that drops
its close result, and SlateDB cleanup failures logged without being returned.

The S3 fixture disables authentication and requests explicit shutdown; it does not
qualify those other paths. Successful service shutdown therefore does not prove
complete retention of cleanup causes.

## Qualification and accounting

Conflicting payloads/work identities, conditional-write collisions and missing
outputs referenced by resolved tasks are typed refusals. Deliberately injected
refusals are separate from unexpected defects. Report unexpected failures with
their stage, identity, cause, recovery decision and evidence reference under the
[execution contract](execution-contract.md).
