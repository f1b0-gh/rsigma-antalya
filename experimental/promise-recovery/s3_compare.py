#!/usr/bin/env python3
"""Crash between real S3 stage effects and real Promise completion records."""

import argparse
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

from compare import (ExperimentError, Promise, ResponseDecodeError, Rsigma,
                     SHUTDOWN_TIMEOUT_SECONDS, identity, require, wait_for)
from contracts import canonical, effect_id, effect_key, make_binding, make_work, metadata, sha256, work_id
from failure_support import Operation, annotate, fail_report, set_context
from s3_boundary import (classify_effects, client, private_file, promise, read_object,
                         retained_effects, verify_object, put_output)
from s3_stage import make_plan


IMAGE = "rustfs/rustfs@sha256:ed9210d6411d77ffceb70d94b964a3cb7d225983368bc25bebe01e995293dcc2"


class WorkerFailure(ExperimentError):
    def __init__(self, returncode, log, remote_failure=None):
        super().__init__("worker exited without the required completion")
        self.returncode, self.log, self.remote_failure = returncode, log, remote_failure
        code = remote_failure.get("code") if isinstance(remote_failure, dict) else "subprocess"
        self.failure_kind = "identity" if code == "identity_conflict" else code
        self.http_status = next((cause.get("status") for cause in remote_failure.get("causes", [])
                                 if cause.get("status") is not None), None) if isinstance(remote_failure, dict) else None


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


def invoke_worker(root, connection, payload_file, binding_file, task, prefix, policy,
                  crash=False, expected_refusal=None, plan_file=None):
    command = [sys.executable, str(Path(__file__).with_name("s3_worker.py")),
               "--config", str(connection), "--binding", str(binding_file),
               "--task", task, "--prefix", prefix, "--policy", policy]
    command.extend(["--plan", str(plan_file)] if plan_file else ["--payload", str(payload_file)])
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("AWS_", "RSIGMA_", "LO_HA_"))}
    log = root / (task.replace(":", "-") + ".log")
    if not crash:
        completed = subprocess.run(command, env=env, capture_output=True, text=True, timeout=30)
        with log.open("a") as output:
            output.write(completed.stdout + completed.stderr)
        lines = completed.stdout.splitlines()
        receipt = None
        decode_error = None
        try:
            receipt = json.loads(lines[-1]) if lines else None
        except ValueError as error:
            decode_error = error
        if completed.returncode != (2 if expected_refusal else 0):
            remote = receipt.get("failure") if isinstance(receipt, dict) else None
            failure = WorkerFailure(completed.returncode, log, remote)
            annotate(failure)
            raise failure from subprocess.CalledProcessError(completed.returncode, command,
                                                            completed.stdout, completed.stderr)
        if not isinstance(receipt, dict):
            raise ResponseDecodeError("missing or malformed worker receipt") from decode_error
        require("resumed worker terminal event", receipt["event"], "refused" if expected_refusal else "completed")
        if expected_refusal:
            require("worker refusal class", receipt["type"], expected_refusal)
            receipt["conditional_put_412"] = any(
                json.loads(line).get("event") == "conditional_put_refused"
                and json.loads(line).get("status") == 412 for line in completed.stdout.splitlines())
            receipt["related_failures"] = [json.loads(line)["failure"] for line in lines
                                            if json.loads(line).get("event") == "conditional_put_refused"]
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


def boundary(root, config, connection, durable, phase, policy, payload, binding, plan=None):
    store = client(config)
    task = f"stage:{phase}:{policy}"
    prefix = f"{phase}/{policy}/"
    set_context(stage=f"{phase}.{policy}", occurrence_id=task, attempt_id=prefix,
                object_ref=f"s3://{config['bucket']}/{prefix}", operation=Operation.WRITE,
                work_id=work_id(binding["work"]), effect_id=effect_id(binding))
    payload_file = root / f"{phase}-{policy}-payload.json"
    payload_file.write_bytes(payload)
    binding_file = root / f"{phase}-{policy}-binding.json"
    binding_file.write_bytes(canonical(binding))
    plan_file = root / f"{phase}-{policy}-plan.json" if plan else None
    if plan_file:
        plan_file.write_bytes(canonical(plan))
    connection.write_text(json.dumps(config))
    effects = lambda: retained_effects(store, config["bucket"], prefix)
    initial = classify_effects([data for _, data in effects()], payload)
    require("unexecuted effect oracle", initial, "unexecuted_or_unconfirmed")
    with durable.process() as process:
        promise(durable.base, "promise.create", {"id": task, "timeoutAt": 4102444800000,
                "param": {"data": canonical(binding).decode("ascii")},
                "tags": {"resonate:external": "true"}})
        committed = invoke_worker(root, connection, payload_file, binding_file, task, prefix, policy,
                                  crash=True, plan_file=plan_file)
        pending = promise(durable.base, "promise.get", {"id": task})
        require("S3 committed but orchestration completion absent", pending["state"], "pending")
        require("S3 effect after worker crash", classify_effects([data for _, data in effects()], payload),
                "effect_committed_completion_pending")
        process.stop(hard=True)
    with durable.process():
        require("completion absent after Promise restart",
                promise(durable.base, "promise.get", {"id": task})["state"], "pending")
        resumed = invoke_worker(root, connection, payload_file, binding_file, task, prefix, policy,
                                plan_file=plan_file)
        resumed_effects = effects()
        require("exact resumed S3 effect count", len(resumed_effects), 2 if policy == "baseline" else 1)
        observed = classify_effects([data for _, data in resumed_effects], payload, "resolved")
        require("resumed effect oracle", observed,
                "repeated" if policy == "baseline" else "already_completed")
        require("resume recognized existing output", resumed["outcome"],
                "executed" if policy == "baseline" else "already_completed")
        require("Promise completion acknowledged",
                promise(durable.base, "promise.get", {"id": task})["state"], "resolved")
    # A further restart must use the retained completion without creating output.
    before = effects()
    with durable.process():
        completed = invoke_worker(root, connection, payload_file, binding_file, task, prefix, policy,
                                  plan_file=plan_file)
        require("resolved stage resume", completed["outcome"], "already_completed")
        require("resolved stage has no new effect", effects(), before)
    return {"initial_oracle": initial, "after_effect_before_ack": "effect_committed_completion_pending",
            "promise_at_crash": "pending", "after_resume": observed,
            "retained_effect_count": len(before), "promise_after_resume": "resolved",
            "completed_resume": completed["outcome"], "key": resumed["key"],
            "crashed_effect_key": committed["key"], "work_id": work_id(binding["work"]),
            "effect_id": effect_id(binding), "input_sha256": binding["work"]["input_sha256"],
            "output_sha256": binding["output_sha256"], "window": binding["work"]["window"],
            "output_bucket": config["bucket"], "input": plan["input"] if plan else None}


def refusal_cases(root, config, connection, durable, binding, payload, result=None):
    store = client(config)
    result = {} if result is None else result
    payload_file = root / "refusal-payload.json"
    payload_file.write_bytes(payload)
    binding_file = root / "refusal-binding.json"
    binding_file.write_bytes(canonical(binding))
    for name in ("conflicting_payload", "same_bytes_wrong_identity", "matching_metadata_wrong_bytes"):
        prefix = f"refusals/{name}/"
        key = effect_key(binding, prefix)
        task = f"refusal:{name}"
        set_context(stage=f"refusal.{name}", occurrence_id=task, attempt_id=prefix,
                    object_ref=f"s3://{config['bucket']}/{key}", operation=Operation.WRITE,
                    work_id=work_id(binding["work"]), effect_id=effect_id(binding))
        stored_payload = payload
        stored_metadata = metadata(binding)
        if name in ("conflicting_payload", "matching_metadata_wrong_bytes"):
            stored_payload = b"!" + payload[1:]
            if name == "conflicting_payload":
                stored_metadata["output-sha256"] = sha256(stored_payload)
        else:
            other_work = dict(binding["work"], rules_sha256="f" * 64)
            other = make_binding(other_work, binding["effect"]["role"],
                                 binding["effect"]["logical_output_id"], payload)
            stored_metadata = metadata(other)
        store.put_object(Bucket=config["bucket"], Key=key, Body=stored_payload, Metadata=stored_metadata)
        with durable.process():
            promise(durable.base, "promise.create", {"id": task, "timeoutAt": 4102444800000,
                    "param": {"data": canonical(binding).decode("ascii")},
                    "tags": {"resonate:external": "true"}})
            refusal = invoke_worker(root, connection, payload_file, binding_file, task, prefix,
                                    "idempotent", expected_refusal="ObservationMismatch")
            require("conflict reached actual conditional PUT", refusal["conditional_put_412"], True)
            require("conflict leaves Promise pending",
                    promise(durable.base, "promise.get", {"id": task})["state"], "pending")
        require("conflict retains exactly the original S3 bytes",
                retained_effects(store, config["bucket"], prefix), [(key, stored_payload)])
        require("conflict retains original S3 identity", store.head_object(
            Bucket=config["bucket"], Key=key)["Metadata"], stored_metadata)
        result[name] = {"status": "refused", "conditional_put_status": 412,
                        "promise_state": "pending", "original_object_unchanged": True,
                        "failure": refusal["failure"], "related_failures": refusal["related_failures"]}

    prefix, task = "refusals/resolved_missing/", "refusal:resolved_missing"
    set_context(stage="refusal.resolved_missing", occurrence_id=task, attempt_id=prefix,
                object_ref=f"s3://{config['bucket']}/{effect_key(binding, prefix)}", operation=Operation.WRITE,
                work_id=work_id(binding["work"]), effect_id=effect_id(binding))
    with durable.process():
        promise(durable.base, "promise.create", {"id": task, "timeoutAt": 4102444800000,
                "param": {"data": canonical(binding).decode("ascii")},
                "tags": {"resonate:external": "true"}})
        completed = invoke_worker(root, connection, payload_file, binding_file, task, prefix, "idempotent")
        require("completed before object deletion",
                promise(durable.base, "promise.get", {"id": task})["state"], "resolved")
    store.delete_object(Bucket=config["bucket"], Key=completed["key"])
    require("effect removed from S3", retained_effects(store, config["bucket"], prefix), [])
    with durable.process():
        refusal = invoke_worker(root, connection, payload_file, binding_file, task, prefix,
                                "idempotent", expected_refusal="LostEffect")
        require("lost effect is not conditionally republished", refusal["conditional_put_412"], False)
        require("lost effect retains resolved Promise",
                promise(durable.base, "promise.get", {"id": task})["state"], "resolved")
    remaining = retained_effects(store, config["bucket"], prefix)
    require("lost effect is not republished", remaining, [])
    result["resolved_missing"] = {"status": "refused", "promise_state": "resolved",
                                  "recovery_state": classify_effects([], payload, "resolved"),
                                  "republished_objects": len(remaining), "failure": refusal["failure"]}
    return result


def input_refusals(root, config, connection, durable, source_bucket, rules_bytes, window, result):
    store = client(config)
    for name, expected, actual, error_type in (
            ("input_changed", b'{"id":"original"}\n', b'{"id":"changed"}\n', "ObservationMismatch"),
            ("input_invalid", b"{broken}\n", b"{broken}\n", "StageDecodeError")):
        key, prefix, task = f"refusals/{name}.ndjson", f"refusals/{name}/", f"refusal:{name}"
        plan = make_plan(source_bucket, key, config["bucket"], "ndjson-to-array")
        work = make_work(expected, "fixture-json/2", rules_bytes, plan, window)
        binding = make_binding(work, "artifact", name, b'[{"id":"original"}]')
        set_context(stage=f"refusal.{name}", occurrence_id=task, attempt_id=prefix,
                    object_ref=f"s3://{source_bucket}/{key}", operation=Operation.WRITE,
                    work_id=work_id(work), effect_id=effect_id(binding))
        store.put_object(Bucket=source_bucket, Key=key, Body=actual)
        plan_file, binding_file = root / f"{name}-plan.json", root / f"{name}-binding.json"
        plan_file.write_bytes(canonical(plan))
        binding_file.write_bytes(canonical(binding))
        with durable.process():
            promise(durable.base, "promise.create", {"id": task, "timeoutAt": 4102444800000,
                    "param": {"data": canonical(binding).decode("ascii")},
                    "tags": {"resonate:external": "true"}})
            refusal = invoke_worker(root, connection, None, binding_file, task, prefix, "idempotent",
                                    expected_refusal=error_type, plan_file=plan_file)
            require("input refusal leaves Promise pending", promise(durable.base, "promise.get", {"id": task})["state"], "pending")
        require("input refusal has no output", retained_effects(store, config["bucket"], prefix), [])
        require("rejected source remains available", read_object(store, source_bucket, key), actual)
        result[name] = {"status": "refused", "promise_state": "pending", "output_objects": 0,
                        "input": plan["input"], "retained_input_sha256": sha256(actual),
                        "failure": refusal["failure"]}


def run(root, rsigma_binary, promise_binary, result=None):
    set_context(stage="s3.prepare", operation=Operation.WRITE)
    durable = Promise(promise_binary, root)
    result = {} if result is None else result
    with Rustfs(root) as lab:
        config = dict(lab.config, promise=durable.base)
        buckets = {stage: "recovery-" + stage for stage in ("sources", "artifacts", "detections", "publications")}
        store = client(config)
        for bucket in buckets.values():
            store.create_bucket(Bucket=bucket)
        result["buckets"] = buckets
        connection = root / "connection.json"
        private_file(connection, json.dumps(config))
        now = int(time.time())
        events = [{"source_id": "one", "kind": "recovery", "host": "fixture", "timestamp": now},
                  {"source_id": "two", "kind": "recovery", "host": "fixture", "timestamp": now + 1}]
        payload = canonical(events)
        source_bytes = b"\n".join(canonical(event) for event in events) + b"\n"
        (root / "source.ndjson").write_bytes(source_bytes)
        rules_bytes = Path(__file__).with_name("rules.yml").read_bytes()
        window = {"clock": "event_time", "field": "timestamp", "unit": "unix_seconds",
                  "start": now + 1 - 3600, "end": now + 1, "bounds": "closed"}
        source_plan = {"format": "fixture-plan/1", "transform": "retain-source"}
        source_work = make_work(source_bytes, "fixture-source/1", rules_bytes, source_plan, window)
        source_binding = make_binding(source_work, "artifact", "source-one", source_bytes)
        source_key = effect_key(source_binding, "input/")
        (root / "source-plan.json").write_bytes(canonical(source_plan))
        (root / "source-binding.json").write_bytes(canonical(source_binding))
        set_context(stage="source.commit", occurrence_id="source-one", attempt_id="input/",
                    object_ref=f"s3://{buckets['sources']}/{source_key}", operation=Operation.WRITE,
                    work_id=work_id(source_work), effect_id=effect_id(source_binding))
        put_output(store, buckets["sources"], source_key, source_bytes, source_binding, True)
        artifact_plan = make_plan(buckets["sources"], source_key, buckets["artifacts"], "ndjson-to-array")
        artifact_work = make_work(source_bytes, "fixture-json/2", rules_bytes, artifact_plan, window)
        artifact_binding = make_binding(artifact_work, "artifact", "batch-one", payload)
        require("fixture input/output hashes are distinct",
                artifact_work["input_sha256"] != artifact_binding["output_sha256"], True)
        for policy in ("baseline", "idempotent"):
            result["artifact_" + policy] = boundary(
                root, dict(config, bucket=buckets["artifacts"]), connection, durable, "artifact", policy,
                payload, artifact_binding, artifact_plan)
        # Actual second stage consumes the S3 object, evaluates it in rsigma, and
        # produces the alert payload subsequently handed to the publication worker.
        detector_plan = {"format": "fixture-detector/1", "input_bucket": buckets["artifacts"],
                         "input_key": result["artifact_idempotent"]["key"],
                         "output_bucket": buckets["detections"], "engine": "rsigma"}
        detector_work = make_work(payload, "fixture-rsigma/1", rules_bytes, detector_plan, window)
        (root / "detector-plan.json").write_bytes(canonical(detector_plan))
        # Effect identity does not depend on the output digest, which is only
        # known after evaluation. Record it before reading or evaluating input.
        detector_identity = make_binding(detector_work, "artifact", "detector-one", b"")
        set_context(stage="detector.evaluate", occurrence_id="detector-one", attempt_id="results/",
                    object_ref=f"s3://{buckets['artifacts']}/{result['artifact_idempotent']['key']}",
                    operation=Operation.READ, work_id=work_id(detector_work), effect_id=effect_id(detector_identity))
        verify_object(store, buckets["artifacts"], result["artifact_idempotent"]["key"],
                      payload, artifact_binding, resolved=True)
        detector_input = read_object(store, buckets["artifacts"], result["artifact_idempotent"]["key"])
        require("detector input bytes match committed artifact", sha256(detector_input), artifact_binding["output_sha256"])
        recovered = json.loads(detector_input)
        require("stage handoff retains event identity and timestamps", recovered, events)
        require("stage events are inside the declared closed window",
                all(window["start"] <= event[window["field"]] <= window["end"] for event in recovered), True)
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
        detector_bytes = detector.output.read_bytes()
        detector_binding = make_binding(detector_work, "artifact", "detector-one", detector_bytes)
        detector_key = effect_key(detector_binding, "results/")
        set_context(stage="detector.commit", object_ref=f"s3://{buckets['detections']}/{detector_key}",
                    operation=Operation.WRITE)
        put_output(store, buckets["detections"], detector_key, detector_bytes, detector_binding, True)
        (root / "detector-binding.json").write_bytes(canonical(detector_binding))
        result["detector_stage"] = {"input_events": len(recovered), "alerts": len(alerts),
                                    "input": {"bucket": buckets["artifacts"], "key": result["artifact_idempotent"]["key"]},
                                    "output": {"bucket": buckets["detections"], "key": detector_key},
                                    "input_sha256": sha256(payload), "output_sha256": sha256(detector_bytes)}
        alert_payload = canonical(alerts[0])
        publication_plan = make_plan(buckets["detections"], detector_key, buckets["publications"], "single-alert-json")
        publication_work = make_work(detector_bytes, "s3-alert-publication/2", rules_bytes, publication_plan, window)
        publication_binding = make_binding(publication_work, "alert", "count-rule:fixture", alert_payload)
        for policy in ("baseline", "idempotent"):
            result["publication_" + policy] = boundary(
                root, dict(config, bucket=buckets["publications"]), connection, durable, "publication", policy,
                alert_payload, publication_binding, publication_plan)
        result["refusals"] = {}
        refusal_cases(root, dict(config, bucket=buckets["publications"]), connection, durable, publication_binding, alert_payload,
                      result["refusals"])
        input_refusals(root, dict(config, bucket=buckets["publications"]), connection, durable,
                       buckets["sources"], rules_bytes, window, result["refusals"])
    return result


def main():
    set_context(stage="s3.preflight", operation=Operation.READ)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rsigma-bin", type=Path, required=True)
    parser.add_argument("--promise-bin", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    root = args.work_dir.resolve()
    root.mkdir(parents=True, exist_ok=False)
    root.chmod(0o700)
    report = {"rustfs_image": IMAGE, "boto3": boto3.__version__, "botocore": botocore.__version__,
              "shutdown_timeout_seconds": SHUTDOWN_TIMEOUT_SECONDS,
              "scope": "fixture workers; actual S3/Promise commits and rsigma evaluation", "observations": {}}
    try:
        report["binaries"] = {"rsigma": identity(args.rsigma_bin.resolve()),
                              "lo_promise": identity(args.promise_bin.resolve())}
        run(root, args.rsigma_bin.resolve(), args.promise_bin.resolve(), report["observations"])
        report["status"] = "passed"
    except BaseException as error:
        fail_report(report, error)
        raise
    finally:
        (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
