# Experimental recovery comparison

> **Historical procedure.** These commands use the [qualification sources at
> `7ff0200b`](https://github.com/f1b0-gh/rsigma-antalya/tree/7ff0200b83593edd6926971161668bc70a2296e8/experimental/promise-recovery). Run them in a separate
> checkout of that revision using its dependency and setup instructions.
> The current distribution omits this harness.

The fixtures stop processes after an input has been evaluated or a storage write
has succeeded. They inspect what survived, then retry. The SQLite profile tests
daemon checkpoints. The Promise profile journals original input and replays it
into a fresh daemon. The S3 fixture tests separately whether replay duplicates
an artifact or a published alert.

## Run

Use Unix, Python 3.11+ and a daemon-enabled `rsigma` binary. The full profile
also needs a compatible `lo-promise-server` with local SlateDB storage,
`GET /ready`, protocol `2026-04-01`, `promise.create` and `promise.get`.
The S3 campaign also uses `promise.settle`. The harness runs loopback processes
and requires a fresh work directory. It retains logs, databases, alerts, executable
and fixture hashes, and a `report.json` listing the profiles that completed.

```sh
python3 experimental/promise-recovery/compare.py \
  --rsigma-bin /absolute/path/to/rsigma \
  --promise-bin /absolute/path/to/lo-promise-server \
  --work-dir local/promise-recovery/run-001
```

To run just the five SQLite cases, use the explicit SQLite profile.

```sh
python3 experimental/promise-recovery/compare.py --profile sqlite \
  --rsigma-bin /absolute/path/to/rsigma \
  --work-dir local/promise-recovery/sqlite-001
```

The harness unit tests use standard-library Python and start no external service.

```sh
python3 -m unittest discover -s experimental/promise-recovery -p 'test_*.py'
```

## Boundaries checked

Two matching events in a one-hour window trigger the rule. Each event carries
its original timestamp and stable source ID. The harness polls live correlation
state after HTTP queue admission. It checks checkpoint contents before killing
the process, and checks process status on shutdown.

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

The SQLite fixture binds the same source namespace, stream and generation on
restart, except in the explicit changed-generation control. A journal entry
stores canonical original JSON under `rsigma:<source_id>`. Duplicate create
can return an existing Promise with different content. The adapter compares
the retained payload and refuses a conflict.

## What the comparison establishes

Inputs evaluated after the last committed checkpoint can disappear from detector
state on a crash. A previously retained journal input can rebuild that state.
Replaying into another fresh daemon emits the same full alert again. This
fixture uses two known IDs in a fixed order. It has no durable discovery cursor
or downstream acknowledgement. Suppression, silences and other non-input state,
late-event retention, power loss and replicated failover are outside its scope.

## S3 stage and publication boundaries

Run with Docker, boto3 and a locally available copy of the RustFS 1.0.4 image
pinned by digest in the script. The tested boto3/botocore version was 1.34.46.
The fixture creates its own credentials and internal network and connects to
the container's private bridge address. It removes the network, container and
credential files on exit. The requested directory retains the S3 data and report.

```sh
python3 experimental/promise-recovery/s3_compare.py \
  --rsigma-bin /absolute/path/to/rsigma \
  --promise-bin /absolute/path/to/lo-promise-server \
  --work-dir local/promise-recovery/s3-run-001
```

The chain reads NDJSON from `recovery-sources`, writes a JSON array to
`recovery-artifacts`, feeds those retained events to the real rsigma daemon,
writes its NDJSON output to `recovery-detections` and publishes the verified
alert to `recovery-publications`. The detector stage runs in the parent fixture.
The source transformation is a fixture implementation.

For artifact creation and publication the worker reads the previous bucket,
writes its output, verifies it by HEAD and GET, then pauses before settling the
Promise. The parent kills the worker there and verifies the Promise stays pending
across a server restart. Recovery compares two policies.

| Policy | Retained effects after resume | Observation |
|---|---|---|
| Fresh S3 key per attempt | Two identical objects | `repeated` |
| Stable effect key and conditional PUT | One verified object | `already_completed` |

The stable write uses SigV4 and `If-None-Match: *`. A 412 triggers verification
of the existing object's identity, metadata and bytes before the worker can settle
the task. A further server restart checks the resolved receipt without another
write. A pending task with a verified effect is
`effect_committed_completion_pending`. Without an object it is
`unexecuted_or_unconfirmed`. A resolved task with a missing object is
`inconsistent_lost` and automatic republication is refused.

## Versioned work, effects, and receipts

Unknown contract versions or fields fail validation. Work/effect IDs hash ASCII
JSON with sorted keys, compact separators and no NaNs. Separate content hashes
cover exact object bytes. An attempt ID is outside the work and effect IDs.
[Record definitions](https://github.com/f1b0-gh/rsigma-antalya/blob/7ff0200b83593edd6926971161668bc70a2296e8/experimental/promise-recovery/contracts.py)

| Record | Bound fields |
| --- | --- |
| `rsigma-work/1` | Input SHA-256, stage version, rule-bundle SHA-256, canonical plan SHA-256, event-time window, replay policy |
| `rsigma-effect/1` | Work ID, effect role (`artifact` or `alert`), logical output ID |
| `rsigma-binding/1` | Complete work and effect records, separate expected output SHA-256 |
| `rsigma-receipt/1` | Work/effect IDs, role, logical output ID, bucket/key, output SHA-256 |

The count fixture binds integer event time in seconds to the inclusive interval
`[end - 3600, end]`. Replay preserves input order and duplicate deliveries.
The plan binds the transformation and storage locations. The worker checks
the input digest after GET and the output digest before publication. S3 HEAD
metadata and GET bytes must both agree with the binding.

## Structured failures and incomplete runs

Live controls cover conflicting bytes at a stable key, matching bytes with the
wrong identity, matching size and metadata with different bytes, a missing
resolved object, changed input and malformed source JSON. The harness verifies
the retained content, Promise state and output count after each refusal.

Versioned `pipeline-failure/1` records preserve the typed failure, stage,
reference, known identity and bounded causes. An ambiguous write needs a
readback before retry. A missing resolved effect or conflicting identity stops
recovery. An unexpected failure or an unknown worker exit leaves the campaign
failed or incomplete with earlier observations retained. A graceful shutdown
must finish within five seconds, even after all effect assertions pass.
[Failure contract](../../tests/pipeline-comparison/failures.py)

## SlateDB writer cleanup witness

The standalone SlateDB 0.18.1 probe makes the in-memory WAL writer's flush
succeed and its close return `WalError::Fenced`. The expected output includes
one close, one logged cleanup failure and `close=Ok(())`. The probe starts no
services and performs no workflow writes.

```sh
cargo run --locked --manifest-path experimental/promise-recovery/slatedb-close/Cargo.toml
```
