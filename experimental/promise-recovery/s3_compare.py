#!/usr/bin/env python3
"""Crash between real S3 stage effects and real Promise completion records."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import signal
import subprocess
import sys
import time

import boto3
import botocore
from botocore.exceptions import ClientError, ConnectionClosedError, EndpointConnectionError

from compare import ExperimentError, Promise, Rsigma, identity, require, wait_for
from s3_boundary import classify_effects, client, private_file, promise, read_object, retained_effects


IMAGE = "rustfs/rustfs@sha256:ed9210d6411d77ffceb70d94b964a3cb7d225983368bc25bebe01e995293dcc2"


class Rustfs:
    def __init__(self, root):
        self.root = root
        self.name = "rsigma-recovery-" + secrets.token_hex(6)
        self.network = None
        self.container = None
        self.config = {"bucket": "recovery-fixture",
                       "access_key": "fixture" + secrets.token_hex(8),
                       "secret_key": secrets.token_hex(24)}

    @staticmethod
    def docker(*args):
        return subprocess.check_output(["docker", *args], text=True,
                                       stderr=subprocess.STDOUT, timeout=45).strip()

    def __enter__(self):
        try:
            self.docker("image", "inspect", IMAGE)
            self.network = self.docker("network", "create", "--internal", self.name)
            data = self.root / "rustfs-data"
            data.mkdir()
            env = self.root / "rustfs.env"
            private_file(env, f"RUSTFS_ACCESS_KEY={self.config['access_key']}\n"
                         f"RUSTFS_SECRET_KEY={self.config['secret_key']}\n")
            self.container = self.docker(
                "create", "--name", self.name, "--network", self.network,
                "--user", f"{os.getuid()}:{os.getgid()}", "--env-file", str(env),
                "--env", "RUSTFS_CONSOLE_ENABLE=false", "--env", "RUSTFS_REGION=us-east-1",
                "--env", "RUSTFS_OBS_LOG_DIRECTORY=", "--env", "RUST_LOG=warn",
                "--mount", f"type=bind,source={data},target=/data", IMAGE, "/data")
            self.docker("start", self.container)
            address = self.docker("inspect", "-f",
                                  "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                                  self.container)
            self.config["endpoint"] = f"http://{address}:9000"
            store = client(self.config)
            def ready():
                if self.docker("inspect", "-f", "{{.State.Running}}", self.container) != "true":
                    raise ExperimentError("owned RustFS container stopped during startup")
                try:
                    store.list_buckets()
                    return True
                except (EndpointConnectionError, ConnectionClosedError):
                    return False
                except ClientError as error:
                    if error.response["ResponseMetadata"]["HTTPStatusCode"] in (500, 503):
                        return False
                    raise
            wait_for("RustFS S3 readiness", ready, bool, timeout=40)
            store.create_bucket(Bucket=self.config["bucket"])
            return self
        except BaseException:
            self.close()
            raise

    def close(self):
        try:
            if self.container:
                try:
                    log = self.docker("logs", self.container)
                    for field in ("access_key", "secret_key"):
                        log = log.replace(self.config[field], "[redacted]")
                    (self.root / "rustfs.log").write_text(log)
                finally:
                    self.docker("rm", "--force", self.container)
                    self.container = None
        finally:
            try:
                if self.network:
                    self.docker("network", "rm", self.network)
                    self.network = None
            finally:
                for name in ("rustfs.env", "connection.json"):
                    (self.root / name).unlink(missing_ok=True)

    def __exit__(self, kind, value, traceback):
        self.close()


def invoke_worker(root, connection, payload_file, task, prefix, policy, crash=False):
    command = [sys.executable, str(Path(__file__).with_name("s3_worker.py")),
               "--config", str(connection), "--payload", str(payload_file),
               "--task", task, "--prefix", prefix, "--policy", policy]
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("AWS_", "RSIGMA_", "LO_HA_"))}
    log = root / (task.replace(":", "-") + ".log")
    if not crash:
        completed = subprocess.run(command, env=env, capture_output=True, text=True, timeout=30)
        with log.open("a") as output:
            output.write(completed.stdout + completed.stderr)
        require("resumed worker exit", completed.returncode, 0)
        receipt = json.loads(completed.stdout.splitlines()[-1])
        require("resumed worker completed", receipt["event"], "completed")
        return receipt
    command.append("--pause-after-effect")
    with log.open("a") as errors:
        child = subprocess.Popen(command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=errors, text=True)
        try:
            if not select.select([child.stdout], [], [], 30)[0]:
                raise ExperimentError("worker did not confirm its S3 effect within 30 seconds")
            line = child.stdout.readline()
            if not line:
                raise ExperimentError(f"worker exited before S3 effect; inspect {log}")
            receipt = json.loads(line)
            require("crash boundary receipt", receipt["event"], "effect_committed")
            require("worker is awaiting completion boundary", child.poll(), None)
            errors.write(line)
            child.kill()
            require("crash boundary worker exit", child.wait(timeout=10), -signal.SIGKILL)
            return receipt
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=10)
            child.stdin.close()
            child.stdout.close()


def boundary(root, config, connection, durable, phase, policy, payload):
    store = client(config)
    task = f"stage:{phase}:{policy}"
    prefix = f"{phase}/{policy}/"
    payload_file = root / f"{phase}-{policy}-payload.json"
    payload_file.write_bytes(payload)
    effects = lambda: retained_effects(store, config["bucket"], prefix)
    initial = classify_effects([data for _, data in effects()], payload)
    require("unexecuted effect oracle", initial, "lost")
    with durable.process() as process:
        promise(durable.base, "promise.create", {"id": task, "timeoutAt": 4102444800000,
                "param": {"data": hashlib.sha256(payload).hexdigest()},
                "tags": {"resonate:external": "true"}})
        committed = invoke_worker(root, connection, payload_file, task, prefix, policy, crash=True)
        pending = promise(durable.base, "promise.get", {"id": task})
        require("S3 committed but orchestration completion absent", pending["state"], "pending")
        require("S3 effect after worker crash", classify_effects([data for _, data in effects()], payload),
                "already_completed")
        process.stop(hard=True)
    with durable.process():
        require("completion absent after Promise restart",
                promise(durable.base, "promise.get", {"id": task})["state"], "pending")
        resumed = invoke_worker(root, connection, payload_file, task, prefix, policy)
        resumed_effects = effects()
        require("exact resumed S3 effect count", len(resumed_effects), 2 if policy == "baseline" else 1)
        observed = classify_effects([data for _, data in resumed_effects], payload)
        require("resumed effect oracle", observed,
                "repeated" if policy == "baseline" else "already_completed")
        require("resume recognized existing output", resumed["outcome"],
                "executed" if policy == "baseline" else "already_completed")
        require("Promise completion acknowledged",
                promise(durable.base, "promise.get", {"id": task})["state"], "resolved")
    # A further restart must use the retained completion without creating output.
    before = effects()
    with durable.process():
        completed = invoke_worker(root, connection, payload_file, task, prefix, policy)
        require("resolved stage resume", completed["outcome"], "already_completed")
        require("resolved stage has no new effect", effects(), before)
    return {"initial_oracle": initial, "after_effect_before_ack": "already_completed",
            "promise_at_crash": "pending", "after_resume": observed,
            "retained_effect_count": len(before), "promise_after_resume": "resolved",
            "completed_resume": completed["outcome"], "key": resumed["key"],
            "crashed_effect_key": committed["key"]}


def run(root, rsigma_binary, promise_binary):
    durable = Promise(promise_binary, root)
    result = {}
    with Rustfs(root) as lab:
        config = dict(lab.config, promise=durable.base)
        connection = root / "connection.json"
        private_file(connection, json.dumps(config))
        now = int(time.time())
        events = [{"source_id": "one", "kind": "recovery", "host": "fixture", "timestamp": now},
                  {"source_id": "two", "kind": "recovery", "host": "fixture", "timestamp": now + 1}]
        payload = json.dumps(events, sort_keys=True).encode()
        for policy in ("baseline", "idempotent"):
            result["artifact_" + policy] = boundary(
                root, config, connection, durable, "artifact", policy, payload)
        # Actual second stage consumes the S3 object, evaluates it in rsigma, and
        # produces the alert payload subsequently handed to the publication worker.
        recovered = json.loads(read_object(client(config), config["bucket"],
                                          result["artifact_idempotent"]["key"]))
        require("stage handoff retains event identity and timestamps", recovered, events)
        detector = Rsigma(rsigma_binary, root, "s3-detector")
        with detector.process():
            for count, event in enumerate(recovered, start=1):
                detector.ingest(event, count)
            wait_for("S3-fed rsigma correlation output", detector.alerts, lambda rows: len(rows) == 1)
        alerts = detector.alerts()
        require("drained S3-fed correlation output count", len(alerts), 1)
        require("S3-fed correlation rule", alerts[0]["rule_id"], "19000000-0000-0000-0000-000000000002")
        require("S3-fed correlation group", alerts[0]["group_key"], [["host", "fixture"]])
        require("S3-fed correlation aggregate", alerts[0]["aggregated_value"], 2.0)
        result["detector_stage"] = {"input_events": len(recovered), "alerts": len(alerts),
                                    "input": result["artifact_idempotent"]["key"]}
        for policy in ("baseline", "idempotent"):
            result["publication_" + policy] = boundary(
                root, config, connection, durable, "publication", policy,
                json.dumps(alerts[0], sort_keys=True).encode())
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rsigma-bin", type=Path, required=True)
    parser.add_argument("--promise-bin", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    root = args.work_dir.resolve()
    root.mkdir(parents=True, exist_ok=False)
    root.chmod(0o700)
    report = {"rustfs_image": IMAGE, "boto3": boto3.__version__, "botocore": botocore.__version__,
              "binaries": {"rsigma": identity(args.rsigma_bin.resolve()),
                           "lo_promise": identity(args.promise_bin.resolve())},
              "scope": "fixture workers; actual S3/Promise commits and rsigma evaluation"}
    try:
        report["observations"] = run(root, args.rsigma_bin.resolve(), args.promise_bin.resolve())
        report["status"] = "passed"
    except BaseException as error:
        report["status"] = "failed"
        report["error"] = {"type": type(error).__name__, "message": str(error)}
        raise
    finally:
        (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
