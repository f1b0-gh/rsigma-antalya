# Open execution issues

These entries describe current qualification limits and reproducible failures.
A successful narrower test does not close an issue. Execution reports and logs
remain in ignored local evidence; the commands below reproduce the cases.

## RSIGMA-WINDOW-001: late-event qualification boundary

**Component:** the pinned upstream daemon's sliding correlation state.

Sliding expiry uses a monotone watermark: the maximum timestamp admitted to
correlation evaluation or supplied by explicit eviction. Decoder/filter/routing
drops and errors do not enter that clock domain. It removes expired entries from every position while
preserving arrival order and original evidence timestamps. Expired late input
does not update correlation state. Snapshot schema 8 retains the watermark,
including when the retained correlation state is empty.

Reproduction: the `late-outside-window` case in
`tests/pipeline-comparison/window_cases.py`, with a five-second `event_count == 2`
rule. Deliver matching events at event times `10, 0, 11`; evaluate SQL at
`10, 10, 11`. Both the daemon and SQL must select `(10,11)` with the original
contribution identities. The same campaign checks the inclusive cutoff and
historical snapshot restore. With `--literal-windows`, the expired occurrence at
time 0 remains missing SQL evaluation coverage; agreeing alert outputs do not
establish completeness. The default mode preserves that original gap and performs
verified read-only recovery at event times `0,10,11` over the complete three-event
inventory. It retains the daemon's monotone-clock results and the fourth excluded
source ordinal. This closes the local SQL-evaluation gap without changing daemon
arrival-order semantics or establishing downstream publication.

Signed clocks are covered by evaluator restart/eviction tests and
the `signed_clock` SQL matrix, including epoch-crossing windows and chained
contribution evidence. SQL microsecond clocks and per-trigger output also have
explicit boundary/dispatch tests; the production daemon remains whole-second.
General arrival-order parity remains unqualified. The separate
[event-time replay profile](execution-contract.md#scheduled-event-time-replay)
qualifies finite frozen inventories, cross-interval session history and explicit
late-snapshot corrections. It does not equate them with daemon arrival-order
state or an unbounded incremental stream. Do not rewrite timestamps or drop duplicate
evidence to make outputs match.

## PIPELINE-COVERAGE-001: gaps between periodic evaluation windows

**Component:** the comparison fixture's periodic correlation schedule.

Correct alert snapshots do not establish complete input evaluation. The literal
periodic schedule can ingest an occurrence after one query and evaluate the next
query after that occurrence has expired. Six of the eighteen declared cases
expect this gap: count and ordered correlation, each with nominal, late and
restart delivery. Detection is unwindowed and has a different coverage contract.

Reproduction: run `tests/pipeline-comparison/run.py --literal-periodic` with the
required binary/output arguments in the disposable Antalya fixture. Inspect each
periodic correlation case's `coverage.json` and
`replay.json`; source ordinal 2 is missing SQL evaluation for nominal/restart,
and ordinal 0 for late delivery. The report must distinguish matched semantic
expectations from `all_data_processed=false`.

The default controller now preserves these six witnesses in `initial-coverage.json`
and `initial-replay.json`, then recovers their missing reads by evaluating the
complete finite inventory at all original event times. Source hashes, physical
delivery identities/multiplicities, completed queries and independent expected
results must agree before recovery receipts are verified. This local recovery
closes the fixture's occurrence gaps without resending inputs; it does not repair
the literal schedule itself or publish the recovered alerts. See
[recovery evidence and limits](completeness.md#fixture-proof-limits).

The separately declared [scheduled replay qualification](execution-contract.md#scheduled-event-time-replay)
covers frozen accepted inventories with an explicit lateness policy, consecutive
emit intervals and per-occurrence receipts, including retries and correction
backfills. This does not close the six literal schedule witnesses. Before claiming
continuous production coverage, the host must enforce the admitted lateness and
source-history policy and reconcile its durable per-occurrence receipts. A wider query alone does not settle duplicate alert
publication or unbounded late arrivals. Preserve gap identities until replay has
verified the missing stage under a declared evaluation contract.

## LO-PROMISE-SHUTDOWN-001: graceful shutdown deadline

**Component:** the explicit `lo-promise-server` binary exercised by the recovery
fixture; the executable hash is recorded in each report.

The recovery fixture accepts an explicit server binary, so shutdown behavior
depends on that binary's storage adapter. A final memtable flush can wait for L0
capacity and exceed the five-second shutdown deadline even after worker effects
have completed. The corrected LO SlateDB adapter selects a final WAL flush;
this repository does not upgrade the supplied server binary automatically.
Record its executable hash and verify shutdown with the full S3 campaign.

Reproduction: run `experimental/promise-recovery/s3_compare.py` with its pinned
RustFS fixture and explicit server binaries. Retain `report.json`, the Promise
server log, worker logs and completion receipts. The process-exit check must
remain enabled. Do not increase the fixture's wait or classify the shutdown
failure as an expected content refusal to obtain a passing report.

Other provider I/O or cleanup can still exceed the five-second boundary.
Already verified S3 effects and resolved tasks must remain
accounted for even when shutdown fails; the failed campaign is not globally
complete.

## LO-CLOSE-ERROR-001: remaining cleanup error reporting limits

**Component:** LO cleanup paths outside the detailed workflow service close.

The workflow service's detailed close path retains admission, backend and reply
channel causes. Its compatibility methods and custom backends using the default
compatibility implementation retain their older error contract. Source review
also identifies an optional GNAP authorizer close that maps storage failures to
a generic unavailable error, and actor cleanup after all senders disappear that
discards its close result. The S3 fixture disables authentication and requests
explicit service shutdown; it does not qualify those paths.

SlateDB itself logs some task/cache cleanup failures without returning them from
close. Preserving errors returned by the adapter cannot recover those omitted
causes. These remain separate reporting work; a successful workflow shutdown
test does not establish exhaustive cleanup error retention.

## Qualification and accounting

Conflicting event payloads, conflicting S3 work identities, conditional-write
collisions, and missing outputs referenced by resolved tasks are separate typed
refusals. Deliberately injected refusals are not automatically product defects.
Unexpected errors remain open with their stage, source/effect identity, cause,
recovery decision and evidence reference. See the
[execution contract](execution-contract.md).
