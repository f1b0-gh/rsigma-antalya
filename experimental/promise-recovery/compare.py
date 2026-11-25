#!/usr/bin/env python3
"""Compare real rsigma checkpoint recovery with a bounded lo-promise inbox."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import time
import urllib.error
import urllib.request


class ExperimentError(Exception):
    """A failed experiment precondition or observation."""


class ObservationMismatch(ExperimentError):
    def __init__(self, boundary, expected, actual):
        super().__init__(f"{boundary}: expected {expected!r}, observed {actual!r}")
        self.boundary, self.expected, self.actual = boundary, expected, actual


class PayloadConflict(ExperimentError):
    """One source identifier was reused for different input."""


class UnexpectedProcessExit(ExperimentError):
    def __init__(self, returncode, log):
        super().__init__(f"process exited before requested stop (status {returncode}); inspect {log}")
        self.returncode, self.log = returncode, log


def require(boundary, actual, expected):
    if actual != expected:
        raise ObservationMismatch(boundary, expected, actual)


def request(base, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        base + path, data=data, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        with error:
            return error.code, json.load(error)


def port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def wait_for(description, read, predicate, timeout=20):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = read()
        if predicate(last):
            return last
        time.sleep(0.05)
    raise ObservationMismatch(description, "condition within timeout", last)


class Process:
    def __init__(self, command, cwd, log, base, ready):
        self.command, self.cwd, self.log = command, cwd, log
        self.base, self.ready = base, ready
        self.child = None
        self.stop_completed = False

    def __enter__(self):
        # Keep ambient daemon settings and HA assignments out of this local fixture.
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("RSIGMA_", "LO_HA_"))}
        with self.log.open("ab") as log:
            self.child = subprocess.Popen(
                self.command, cwd=self.cwd, env=env, stdout=log, stderr=log
            )
        try:
            def ready():
                if self.child.poll() is not None:
                    raise ExperimentError(f"process exited; inspect {self.log}")
                try:
                    return request(self.base, self.ready)[0]
                except (urllib.error.URLError, TimeoutError, ConnectionError):
                    return None
            wait_for("server readiness", ready, lambda status: status == 200)
        except BaseException:
            self.stop(hard=True)
            raise
        return self

    def stop(self, hard=False):
        if self.child is None or self.stop_completed:
            return
        result = self.child.poll()
        if result is not None:
            raise UnexpectedProcessExit(result, self.log)
        self.child.send_signal(signal.SIGKILL if hard else signal.SIGINT)
        try:
            result = self.child.wait(timeout=20)
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait()
            raise ExperimentError(f"shutdown timed out; inspect {self.log}")
        require("requested process exit", result, -signal.SIGKILL if hard else 0)
        self.stop_completed = True

    def __exit__(self, kind, value, traceback):
        self.stop(hard=kind is not None)


class Rsigma:
    def __init__(self, binary, root, name, database=False, interval=3600):
        self.directory = root / name
        self.directory.mkdir()
        self.base = f"http://127.0.0.1:{port()}"
        self.output = self.directory / "detections.ndjson"
        self.db = self.directory / "state.sqlite"
        config = self.directory / "config.yml"
        config.write_text("{}\n")
        self.command = [str(binary), "engine", "daemon", "--config", str(config),
                        "--rules", str(Path(__file__).with_name("rules.yml").resolve()),
                        "--input", "http", "--api-addr", self.base.removeprefix("http://"),
                        "--timestamp-field", "timestamp", "--output", f"file://{self.output}"]
        if database:
            self.command += ["--state-db", str(self.db), "--state-save-interval", str(interval)]

    def process(self):
        return Process(self.command, self.directory, self.directory / "daemon.log",
                       self.base, "/readyz")

    def entries(self):
        status, state = request(self.base, "/api/v1/correlations/state")
        require("correlation introspection HTTP", status, 200)
        return sum(group["entries"] for group in state["groups"])

    def ingest(self, event, expected):
        status, _ = request(self.base, "/api/v1/events", event)
        require("HTTP input accepted", status, 200)
        # Input HTTP success is queue admission; separately wait for evaluation.
        wait_for("evaluated input", self.entries, lambda count: count == expected)

    def saved_rows(self):
        with sqlite3.connect(f"file:{self.db}?mode=ro", uri=True) as database:
            return database.execute("SELECT count(*) FROM rsigma_correlation_state").fetchone()[0]

    def saved_entries(self):
        with sqlite3.connect(f"file:{self.db}?mode=ro", uri=True) as database:
            row = database.execute("SELECT snapshot FROM rsigma_correlation_state").fetchone()
        if row is None:
            return 0
        snapshot = json.loads(row[0])
        return sum(len(state["EventCount"]["timestamps"])
                   for groups in snapshot["windows"].values() for _, state in groups)

    def alerts(self):
        if not self.output.exists():
            return []
        return [json.loads(line) for line in self.output.read_text().splitlines() if line]


class Promise:
    def __init__(self, binary, root):
        self.directory = root / "promise"
        self.directory.mkdir()
        storage = self.directory / "objects"
        storage.mkdir()
        self.base = f"http://127.0.0.1:{port()}"
        config = self.directory / "config.json"
        config.write_text(json.dumps({"storage": {"kind": "local", "path": str(storage)},
                                      "database_path": "rsigma-inbox",
                                      "bind": self.base.removeprefix("http://")}))
        self.command = [str(binary), "--config", str(config)]

    def process(self):
        return Process(self.command, self.directory, self.directory / "server.log",
                       self.base, "/ready")

    def call(self, kind, data):
        status, body = request(self.base, "/", {
            "kind": kind, "head": {"corrId": "recovery", "version": "2026-04-01"},
            "data": data,
        })
        require(f"{kind} HTTP", status, 200)
        require(f"{kind} protocol", body["head"]["status"], 200)
        return body["data"]["promise"]

    def retain(self, event):
        payload = json.dumps(event, sort_keys=True, separators=(",", ":"))
        record = self.call("promise.create", {
            "id": f"rsigma:{event['source_id']}", "timeoutAt": 4102444800000,
            "param": {"data": payload}, "tags": {"resonate:external": "true"},
        })
        # The service returns the original record on duplicate create. Compare
        # payloads ourselves; do not mistake protocol success for equal inputs.
        if record["param"].get("data") != payload:
            raise PayloadConflict(f"retained payload differs for {event['source_id']}")
        return record

    def recover(self, source_id):
        record = self.call("promise.get", {"id": f"rsigma:{source_id}"})
        return json.loads(record["param"]["data"])


def run(rsigma_binary, promise_binary, root):
    now = int(time.time())
    first = {"source_id": "one", "kind": "recovery", "host": "fixture", "timestamp": now}
    second = dict(first, source_id="two", timestamp=now + 1)
    observations = {}

    # Acknowledged and evaluated HTTP input precedes the periodic checkpoint.
    gap = Rsigma(rsigma_binary, root, "sqlite-gap", database=True)
    with gap.process() as process:
        gap.ingest(first, 1)
        require("checkpoint not yet written", gap.saved_rows(), 0)
        process.stop(hard=True)
    with gap.process():
        observations["sqlite_before_checkpoint_after_kill"] = gap.entries()
        require("uncheckpointed input after kill", gap.entries(), 0)

    saved = Rsigma(rsigma_binary, root, "sqlite-checkpoint", database=True, interval=1)
    with saved.process() as process:
        saved.ingest(first, 1)
        wait_for("periodic checkpoint includes input", saved.saved_entries, lambda count: count == 1)
        process.stop(hard=True)
    with saved.process():
        observations["sqlite_after_checkpoint_after_kill"] = saved.entries()
        require("checkpointed input after kill", saved.entries(), 1)

    graceful = Rsigma(rsigma_binary, root, "sqlite-graceful", database=True)
    with graceful.process():
        graceful.ingest(first, 1)
    with graceful.process():
        observations["sqlite_graceful_restart"] = graceful.entries()
        require("graceful snapshot recovery", graceful.entries(), 1)
        graceful.ingest(first, 2)
        observations["sqlite_duplicate_source_id_entries"] = graceful.entries()

    durable = Promise(promise_binary, root)
    replay = Rsigma(rsigma_binary, root, "promise-replay")
    with durable.process() as promise_process:
        original = durable.retain(first)
        require("duplicate promise create retains record", durable.retain(first), original)
        try:
            durable.retain(dict(first, host="changed"))
        except PayloadConflict:
            observations["adapter_payload_conflict"] = "refused"
        else:
            raise ExperimentError("adapter accepted conflicting source identifier")
        with replay.process() as daemon_process:
            replay.ingest(first, 1)
            daemon_process.stop(hard=True)
        promise_process.stop(hard=True)

    with durable.process():
        require("durable inbox after kill", durable.recover("one"), first)
        with replay.process():
            require("fresh daemon before replay", replay.entries(), 0)
            replay.ingest(durable.recover("one"), 1)
            observations["promise_replayed_after_both_killed"] = replay.entries()
            durable.retain(second)
            replay.ingest(durable.recover("two"), 2)
            wait_for("first correlation output", replay.alerts, lambda rows: len(rows) >= 1)
        first_alerts = replay.alerts()
        before = len(first_alerts)
        with replay.process():
            # Known IDs/order are deliberately a bounded fixture, not a durable
            # production source cursor or discoverable journal index.
            for count, source_id in enumerate(("one", "two"), start=1):
                replay.ingest(durable.recover(source_id), count)
            wait_for("repeated output after replay", replay.alerts, lambda rows: len(rows) > before)
        observations["promise_replay_alerts_first_run"] = before
        observations["promise_replay_alerts_after_second_run"] = len(replay.alerts())
        require("replay duplicates correlation output", len(replay.alerts()), before + 1)
        require_replayed_alerts(first_alerts, replay.alerts())
        observations["promise_replayed_alert_payload_equal"] = True
    return observations


def require_replayed_alerts(first_alerts, replayed_alerts):
    require("initial correlation alert count", len(first_alerts), 1)
    require("replayed correlation alert count", len(replayed_alerts), 2)
    # The fixture emits no processing-time metadata. Compare the entire payload,
    # including rule, group, aggregate, and any evidence fields the server emits.
    require("replayed correlation alert identity and evidence", replayed_alerts, first_alerts * 2)


def identity(path):
    with path.open("rb") as binary:
        return {"path": str(path), "sha256": hashlib.file_digest(binary, "sha256").hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rsigma-bin", type=Path, required=True)
    parser.add_argument("--promise-bin", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True,
                        help="new evidence directory (use ignored local/promise-recovery/RUN)")
    args = parser.parse_args()
    root = args.work_dir.resolve()
    root.mkdir(parents=True, exist_ok=False)
    binaries = {"rsigma": identity(args.rsigma_bin.resolve()),
                "lo_promise": identity(args.promise_bin.resolve())}
    report = {"binaries": binaries, "fixture": identity(Path(__file__).with_name("rules.yml")),
              "scope": "local process crash; two-event bounded replay"}
    try:
        report["observations"] = run(args.rsigma_bin.resolve(), args.promise_bin.resolve(), root)
        report["status"] = "passed"
    except (ExperimentError, OSError, urllib.error.URLError, ValueError, KeyError,
            subprocess.SubprocessError, sqlite3.Error) as error:
        report["status"] = "failed"
        report["error"] = {"type": type(error).__name__, "message": str(error)}
        raise
    finally:
        (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
