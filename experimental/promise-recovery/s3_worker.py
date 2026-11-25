#!/usr/bin/env python3
"""Fixture worker: S3 output commit followed by a separate Promise completion."""

import argparse
import json
from pathlib import Path
import sys
import uuid

from compare import ExperimentError, require
from contracts import (canonical, effect_id, effect_key, make_receipt, receipt_key, verify_receipt,
                       verify_task_binding, validate_binding, work_id)
from failure_support import Operation, record, scope, set_context
from s3_boundary import client, promise, put_output, verify_object
from s3_stage import load_output


def work(config, payload, binding, task, prefix, policy, pause):
    set_context(stage="worker.effect", occurrence_id=task, object_ref=f"s3://{config['bucket']}/{prefix}",
                attempt_id=prefix, work_id=binding["effect"]["work_id"], effect_id=effect_id(binding),
                operation=Operation.WRITE)
    store = client(config)
    retained = promise(config["promise"], "promise.get", {"id": task})
    with scope(stage="promise.binding.verify", operation=Operation.READ):
        verify_task_binding(retained, binding, payload)
    if retained["state"] == "resolved":
        receipt = json.loads(retained["value"]["data"])
        with scope(stage="promise.receipt.verify", operation=Operation.READ):
            key = receipt_key(receipt, binding, prefix, policy)
            verify_receipt(receipt, binding, config["bucket"], key)
        verify_object(store, config["bucket"], key, payload, binding, resolved=True)
        print(json.dumps({"event": "completed", "outcome": "already_completed",
                          "completion": "resolved", "key": receipt["key"]}), flush=True)
        return
    require("pending stage before execution", retained["state"], "pending")
    key = effect_key(binding, prefix, None if policy == "idempotent" else str(uuid.uuid4()))
    outcome = put_output(store, config["bucket"], key, payload, binding, policy == "idempotent")
    receipt = make_receipt(binding, config["bucket"], key)
    print(json.dumps({"event": "effect_committed", "outcome": outcome, **receipt}), flush=True)
    if pause:
        # Parent leaves stdin open and kills this worker after observing the
        # receipt. No Promise completion has been submitted at this boundary.
        sys.stdin.readline()
        raise ExperimentError("crash-boundary worker resumed without its requested SIGKILL")
    resolved = promise(config["promise"], "promise.settle", {
        "id": task, "state": "resolved", "value": {"data": canonical(receipt).decode("ascii")},
    })
    require("durable stage completion", resolved["state"], "resolved")
    verify_receipt(json.loads(resolved["value"]["data"]), binding, config["bucket"], key)
    print(json.dumps({"event": "completed", "completion": "resolved", "outcome": outcome,
                      **receipt}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--payload", type=Path)
    source.add_argument("--plan", type=Path)
    parser.add_argument("--binding", type=Path, required=True)
    parser.add_argument("--task", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--policy", choices=("baseline", "idempotent"), required=True)
    parser.add_argument("--pause-after-effect", action="store_true")
    args = parser.parse_args()
    set_context(stage="worker.prepare", occurrence_id=args.task, object_ref=str(args.binding),
                attempt_id=args.prefix, operation=Operation.READ)
    try:
        config = json.loads(args.config.read_text())
        binding = json.loads(args.binding.read_text())
        validate_binding(binding)
        set_context(work_id=work_id(binding["work"]), effect_id=effect_id(binding))
        payload = (load_output(client(config), config["bucket"], json.loads(args.plan.read_text()), binding)
                   if args.plan else args.payload.read_bytes())
        work(config, payload, binding, args.task,
             args.prefix, args.policy, args.pause_after_effect)
    except BaseException as error:
        failure = record(error)
        event = "refused" if failure["status"] == "failed" else failure["status"]
        print(json.dumps({"event": event, "type": type(error).__name__, "failure": failure}), flush=True)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
