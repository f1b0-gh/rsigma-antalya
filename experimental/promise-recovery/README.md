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

Python 3.11 or later, a daemon-enabled rsigma executable, and a compatible
lo-promise server executable are required. The harness has no third-party Python
dependencies and performs no builds or downloads. This applies to `compare.py`
and the unit tests; the S3 runner additionally requires boto3. On Unix, it launches servers
on loopback ports, sends SIGKILL at explicit boundaries, and uses SIGINT for
graceful shutdown. Use disposable local evidence directories.

```sh
python3 experimental/promise-recovery/compare.py \
  --rsigma-bin /absolute/path/to/rsigma \
  --promise-bin /absolute/path/to/lo-promise-server \
  --work-dir local/promise-recovery/run-001
```

The work directory must not exist. It retains process logs, SQLite databases,
SlateDB objects, emitted alerts, and `report.json`. The report identifies both
executables and the rule fixture by SHA-256; these hashes identify the tested
artifacts, not their source revision. Build provenance remains the caller's
responsibility. An incompatible API or failed observation fails the run rather
than silently skipping a scenario.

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
| Promise, retry creation with the same ID and payload | Original record is returned |
| Promise, same ID with different payload | Adapter refuses the conflicting input |
| Kill both servers after retained input was evaluated | Promise retains the original input; replay rebuilds one entry in fresh rsigma |
| Replay both retained inputs into another fresh rsigma | The same correlation alert is emitted again |

SQLite inspection is read-only. The first scenario checks that no checkpoint
exists; the second waits until the actual saved window contains the input. It
does not infer persistence from elapsed time. The one-second save interval is
used only for the periodic checkpoint scenario; the others use one hour.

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

The first stage uses a deterministic two-event fixture as its output; it is
not a normalization performance test. A child fixture worker performs actual
S3 PUT, HEAD, and GET operations. Only after checking the retained bytes and
SHA-256 metadata does it announce that the effect is committed. The parent
kills it with SIGKILL at that point, before any `promise.settle` request. The
Promise is verified pending both before and after restarting its server.

Recovery runs the worker again and compares two explicit policies:

| Policy | Retained effects after resume | Oracle |
| --- | --- | --- |
| Baseline: each attempt chooses a fresh S3 key | Two identical output objects | `repeated` |
| Idempotent: stable stage/effect key with conditional PUT | One verified output object | `already_completed` |

The oracle lists objects directly and compares every object's complete bytes
with the expected stage output. No retained objects is `lost`; a changed
payload fails the experiment. An unexecuted prefix serves as the negative
control for the lost-effect oracle. The experiment does not induce object
loss in RustFS.

The idempotent worker sends `If-None-Match: *` with SigV4. A 412 response alone
is not success: HEAD/GET must establish that the existing object is the
required output. The resumed worker then sends a real `promise.settle` request
after verifying the supplied output digest matches the task's retained input
binding. That binding is checked for both pending and already-resolved tasks.
The worker requires a resolved response. A further Promise server restart verifies
that a resolved stage is recognized without creating another output object.

The detector stage reads its two events from the retained S3 artifact and
feeds the actual rsigma HTTP input. The harness verifies the resulting
correlation rule, group, and aggregate. That exact alert becomes the next
worker's S3 publication payload. The publication cases repeat the crash
between S3 acceptance and Promise acknowledgement, comparing fresh attempt
keys with a stable idempotent alert key. The sink in this experiment is S3;
it does not represent acknowledgement semantics of NATS or another bus.

These are single-worker fixture protocols, not a production coordinator or
an upstream rsigma storage adapter. They do not qualify fencing, competing
workers, source cursor discovery, garbage collection, ambiguous responses,
or atomic transactions spanning S3, detector state, and Promise. Stable S3
effect identity is the tested sink policy; durable orchestration alone does
not preserve detector state or make downstream effects duplicate-free.
