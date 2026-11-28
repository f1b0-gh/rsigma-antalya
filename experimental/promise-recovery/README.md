# Experimental recovery comparison

The experiment covers three separate failure boundaries:

1. An intermediate S3 artifact exists, but its stage completion is not recorded.
2. An event was evaluated, but detector state was not checkpointed.
3. An alert was published to the S3 fixture sink, but publication was not acknowledged.

`compare.py` checks detector checkpoint/replay behavior. `s3_compare.py` chains
S3 input artifacts, real rsigma evaluation, and S3 alert publication, with real
lo-promise completion records. Both use an independent observation of retained
effects rather than treating orchestration status as detector or sink state.

This isolated experiment compares the real rsigma daemon's periodic SQLite
checkpoints with a small input journal backed by the real `lo-promise-server`
HTTP API and its local SlateDB storage. The journal variant runs rsigma without
`--state-db` and rebuilds correlation state by replaying retained input.

This changes the recovery architecture. It does not implement a drop-in
replacement for `SqliteStateStore`, or claim that one storage engine is more
reliable. In particular, input retention and output idempotency are separate
problems.

## Run

Python 3.11 or later and a daemon-enabled rsigma executable are required. The
default full comparison also requires a compatible lo-promise server executable.
The harness has no third-party Python
dependencies and performs no builds or downloads. This applies to `compare.py`
and the unit tests; the S3 runner additionally requires boto3. On Unix, it launches servers
on loopback ports, sends SIGKILL at explicit boundaries, and uses SIGINT for
graceful shutdown. Use disposable local evidence directories.
Graceful shutdown has a five-second deadline. Exceeding it kills and reaps the
process and fails the campaign, even if its earlier effects were observed.

```sh
python3 experimental/promise-recovery/compare.py \
  --rsigma-bin /absolute/path/to/rsigma \
  --promise-bin /absolute/path/to/lo-promise-server \
  --work-dir local/promise-recovery/run-001
```

The work directory must not exist. It retains process logs, SQLite databases,
SlateDB objects, emitted alerts, and `report.json`. The report identifies selected
executables and the rule fixture by SHA-256; these hashes identify the tested
artifacts, not their source revision. Build provenance remains the caller's
responsibility. An incompatible API or failed observation fails the run rather
than silently skipping a scenario.

To qualify only the daemon's SQLite process-crash boundaries, without a Promise
service, select the explicit profile:

```sh
python3 experimental/promise-recovery/compare.py --profile sqlite \
  --rsigma-bin /absolute/path/to/rsigma \
  --work-dir local/promise-recovery/sqlite-001
```

The default `full` profile still requires `--promise-bin`. Reports separate
requested and completed profiles; a successful `sqlite` report does not include
Promise replay or S3 publication. A missing binary fails the selected campaign.

Focused harness regression checks run without servers:

```sh
python3 -m unittest discover -s experimental/promise-recovery -p 'test_*.py'
```

An already-exited process fails the experiment unless a previous intentional
stop completed and its exit status was checked. The duplicate-alert check
compares full alert payloads, including rule, group, aggregate, and any emitted
evidence, as well as their counts.

The Promise API must support protocol version `2026-04-01`, `promise.create`,
`promise.get`, `GET /ready`, and local storage configured through `--config`.
The existing `../lo/crates/lo-promise/server` provides this interface. The
`../lo-boundaries` checkout separates the runtime into `lo-promise-runtime`;
this harness does not require that Rust API or assume both binaries are
interchangeable. Authentication is absent only on the fixture's loopback server.

## Boundaries checked

The rule counts two matching events in a one-hour window. Every input includes
a stable source ID and original event timestamp. HTTP input success is queue
admission, so the harness separately waits for live correlation introspection
to confirm evaluation before stopping rsigma.

| Scenario | Assertion |
| --- | --- |
| SQLite, kill after evaluation but before first checkpoint | Restart has zero retained entries |
| SQLite, kill after a checkpoint containing the input | Restart retains one entry |
| SQLite, graceful shutdown | Restart retains one entry |
| SQLite, submit the same source ID again after restart | Count increases to two; HTTP ingestion does not deduplicate that field |
| SQLite, reopen a saved checkpoint with a changed source generation | Old state is refused with a source-identity diagnostic; zero entries are restored |
| Promise, retry creation with the same ID and payload | Original record is returned |
| Promise, same ID with different payload | Adapter refuses the conflicting input |
| Kill both servers after retained input was evaluated | Promise retains the original input; replay rebuilds one entry in fresh rsigma |
| Replay both retained inputs into another fresh rsigma | The same correlation alert is emitted again |

SQLite inspection is read-only. The first scenario checks that no checkpoint
exists; the second waits until the actual saved window contains the input. It
does not infer persistence from elapsed time. The one-second save interval is
used only for the periodic checkpoint scenario; the others use one hour.
Each SQLite fixture declares a stable namespace, stream and generation across
restarts. The current snapshot contract refuses unbound input sources, even when
the database and rule paths match. The changed-generation control verifies the
specific refusal reason in the daemon log, as well as the empty live state.

The journal stores canonical event JSON in the Promise's `param.data`, keyed by
`rsigma:<source_id>`, with a fixed timeout in 2100. The service's duplicate-create
contract returns the retained record even when supplied input changes. The
adapter therefore compares the returned payload and raises `PayloadConflict`;
this refusal is an adapter policy, not a Promise protocol refusal.

## What the comparison establishes

The checkpoint gap concerns the ordering of input acceptance, evaluation, and
state persistence. A successful SQLite transaction is not contradicted when
work performed after the last checkpoint is absent on restart. Retaining input
before evaluating it provides replay material for that gap.

Durable replay alone does not provide exactly-once alerts: the experiment
explicitly requires the repeated alert to remain visible. It does not persist
an output receipt or atomically couple evaluation, source acknowledgement, and
delivery. Replaying into a fresh daemon also does not restore suppression,
silences, dispositions, risk, or other non-input state.

The journal is deliberately bounded to two known IDs in a fixed order. The
harness does not implement durable ID discovery, a source cursor, journal
retention/compaction, concurrent ingestion, or a production worker. It tests
successful responses followed by process crashes, not a crash inside commit,
an ambiguous/lost response, disk corruption, host power loss, or replicated HA.
Inputs retain their event timestamps; production replay would additionally
need a defined ordering and retention policy for late or expired events.

No NATS, ClickHouse, remote object store, or authentication service is used.
The experiment can identify missing persistence and idempotency boundaries
without treating SQLite replacement as sufficient to fix them.

## S3 stage and publication boundaries

`s3_compare.py` additionally needs Docker and `boto3` (qualified with boto3 and
botocore 1.34.46; actual versions are recorded). It uses the already-local RustFS
1.0.4 image pinned by digest in the script; it does not pull images or install
dependencies. Run it with the same binary flags and a different fresh work
directory:

```sh
python3 experimental/promise-recovery/s3_compare.py \
  --rsigma-bin /absolute/path/to/rsigma \
  --promise-bin /absolute/path/to/lo-promise-server \
  --work-dir local/promise-recovery/s3-run-001
```

The runner owns a disposable internal Docker network and RustFS container,
connects through that container's private bridge address without publishing a
host port, and generates fixture credentials in private
files. It removes its container, network, and credential files on exit. S3
data, server logs, worker receipts, and the report remain in the supplied work
directory for inspection. No ambient AWS credentials or account are used.

The chain uses four distinct buckets: `recovery-sources` → `recovery-artifacts`
→ `recovery-detections` → `recovery-publications`. Each stage reads the previous
bucket and commits its output to the next. Local payload files remain independent
expectations and diagnostic evidence; they are not the chained workers' inputs.

The first worker reads a deterministic two-event NDJSON source object and
converts it into a JSON array. This fixture does not invoke debinarizr or
Normalizr. A child fixture worker performs actual S3 PUT, HEAD, and GET
operations. Only after checking the retained bytes and
SHA-256 metadata does it announce that the effect is committed. The parent
kills it with SIGKILL at that point, before any `promise.settle` request. The
Promise is verified pending both before and after restarting its server.

Recovery runs the worker again and compares two explicit policies:

| Policy | Retained effects after resume | Oracle |
| --- | --- | --- |
| Baseline: each attempt chooses a fresh S3 key | Two identical output objects | `repeated` |
| Idempotent: stable stage/effect key with conditional PUT | One verified output object | `already_completed` |

The oracle lists objects directly and compares every object's complete bytes
with the expected stage output. A pending task with no object is
`unexecuted_or_unconfirmed`; absence alone does not establish loss. A pending
task with a verified object is `effect_committed_completion_pending`. A
resolved task with its verified object is `already_completed`. More than one
retained effect is `repeated`. A resolved task whose object is absent is
`inconsistent_lost` and recovery refuses to republish it automatically.

The idempotent worker sends `If-None-Match: *` with SigV4. A 412 response alone
is not success: HEAD/GET must establish that the existing object is the
required output. The resumed worker then sends a real `promise.settle` request
after verifying the complete expected work/effect binding and the separate
output digest against the Promise. That binding is checked for both pending
and already-resolved tasks.
The worker requires a resolved response. A further Promise server restart verifies
that a resolved stage is recognized without creating another output object.

The detector stage reads its two events from the retained S3 artifact and
feeds the actual rsigma HTTP input. The harness verifies the resulting
correlation rule, group, and aggregate, then commits the detector's NDJSON output
to the detections bucket. The publication worker reads that S3 object, verifies
its input hash and extracts its single alert. The publication cases repeat the crash
between S3 acceptance and Promise acknowledgement, comparing fresh attempt
keys with a stable idempotent alert key. The sink in this experiment is S3;
it does not represent acknowledgement semantics of NATS or another bus.

These are single-worker fixture protocols, not a production coordinator or
an upstream rsigma storage adapter. They do not qualify fencing, competing
workers, source cursor discovery, garbage collection, ambiguous responses,
or atomic transactions spanning S3, detector state, and Promise. Stable S3
effect identity is the tested sink policy; durable orchestration alone does
not preserve detector state or make downstream effects duplicate-free.

## Versioned work, effects, and receipts

The standard-library-only [contracts.py](contracts.py) defines these fixture
schemas. Unknown versions or fields are refused. Canonical identity encoding
uses ASCII JSON with sorted keys, compact separators, and no NaN values.
Content hashes cover exact bytes rather than semantic JSON equivalence.

| Record | Bound fields |
| --- | --- |
| `rsigma-work/1` | Input SHA-256, stage version, rule-bundle SHA-256, canonical plan SHA-256, event-time window, replay policy |
| `rsigma-effect/1` | Work ID, effect role (`artifact` or `alert`), logical output ID |
| `rsigma-binding/1` | Complete work and effect records, separate expected output SHA-256 |
| `rsigma-receipt/1` | Work/effect IDs, role, logical output ID, bucket/key, output SHA-256 |

Work IDs hash the canonical work record; effect IDs hash the canonical effect
record. A changed stage, rule bundle, plan, input, or window creates a different
work identity. An attempt ID is deliberately absent from those identities.
The stable S3 key includes the effect ID. The baseline fixture adds a fresh
attempt suffix to demonstrate repeated effects; its receipt still binds the
work/effect prefix. Changing only the output bytes keeps the effect identity
and creates a conflict against the expected output hash.

The Promise parameter contains the full binding. Its resolved value contains
the versioned receipt, which is checked both in the settlement response and
on later recovery. S3 metadata carries the format, work ID, effect ID, and
output hash. HEAD metadata and GET bytes must match the expected binding;
matching content under a different work/rule identity is refused. These
hashes bind fixture identity; they are not an authorization mechanism.

The count fixture declares event time in integer Unix seconds, using the
`timestamp` field and the inclusive interval `[end - 3600, end]`. Both events
are checked against those bounds before evaluation. The replay policy keeps
input order and `source_id` values, including duplicate deliveries. That
qualification window is part of work identity; it does not assert that a
detector checkpoint or a source watermark exists. The SQLite/replay runner
tests that separate boundary.

Input and output hashes are exercised with different encodings: the first
stage binds source NDJSON and produces a JSON array; publication binds the
detector's NDJSON output and publishes one canonical alert object. The chained
worker receives an `s3-stage-plan/1` and a binding. The work's plan digest binds
the input bucket/key, output bucket and transformation; the work's input digest
is checked against GET bytes before transformation. The expected output digest
is checked before publication. Unknown transformations, substituted locations,
changed input bytes and malformed JSON are refused. The four output-refusal
cases below still use directly supplied payloads to isolate output validation.

Detector processing and its output commit run in the parent fixture; they are
not an independently leased Promise task. The experiment does not yet implement
durable error buckets or test SQL execution between S3 buckets. Failure records
and retained source/output objects remain available in the run evidence.

Six additional live RustFS cases exercise refusals:

- A conditional PUT encounters an existing key with conflicting bytes. The
  actual 412 is recorded; the original object remains unchanged and the
  Promise remains pending.
- The same key contains the expected bytes but metadata for a different rule
  identity. The actual 412 is followed by a binding refusal, with the object
  unchanged and Promise pending.
- The same key contains bytes of the expected length and the expected identity
  metadata, but the bytes differ. HEAD succeeds; GET verification refuses
  reuse and leaves the object unchanged and Promise pending.
- A successfully resolved task's object is deliberately deleted. After a
  Promise server restart, recovery reports the missing effect and refuses to
  republish; the Promise remains resolved and the object remains absent.
- Changed source bytes fail the input digest check before any output is written.
  The source remains retained and the task remains pending.
- Malformed source JSON fails decoding with its original cause and S3 reference.
  The source remains retained, the output bucket receives no effect for that
  task, and the task remains pending for correction and replay.

## Structured failures and incomplete runs

Both runners and the worker use the shared
[failure contract](../../tests/pipeline-comparison/failures.py) through
[failure_support.py](failure_support.py). Reports contain versioned
`pipeline-failure/1` records with a typed code, stage, object/occurrence
reference, work/effect identity when known, operation direction, recovery
action, and bounded source-cause records. Raw exceptions remain attached in
process; reports omit exception messages, commands, credentials, and response
bodies. A process failure includes its actual exit status and a separate log
proof reference.

Write timeouts and uncertain subprocess exits require checking existing
effects before retry. Corrupt content, conflicting identity, and a missing
effect referenced by a resolved task stop recovery. Unknown exceptions produce
an incomplete outcome and cannot establish completion. Malformed write
responses also require checking retained effects; a failed response decode
does not establish that a submitted mutation was absent.

Expected refusal cases retain their typed failure records and the actual S3
412/404 causes. The containing scenario succeeds only after its additional
state assertions pass. An unexpected worker or service failure fails or marks
the run incomplete, preserves observations from already-finished scenarios,
and does not mark the interrupted scenario complete. Graceful service exits
remain checked even when all preceding worker assertions passed.

## SlateDB writer cleanup witness

The standalone probe opens an in-memory SlateDB 0.18.1 database with a WAL
writer whose flush succeeds and whose close returns `WalError::Fenced`. It
requests the same final WAL flush as the Promise workflow adapter. The
dependency lock pins the same LO object-store revision.

```sh
cargo run --locked --manifest-path experimental/promise-recovery/slatedb-close/Cargo.toml
```

The expected output includes one writer close, one logged fenced cleanup
failure and `close=Ok(())`. A change to this boundary fails the probe.
It performs no workflow writes and starts no external services. Use the S3
campaign above to qualify workflow effects, recovery and the five-second
process-exit gate.
