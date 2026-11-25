#!/usr/bin/env python3
"""Fixture worker: S3 output commit followed by a separate Promise completion."""

import argparse
import json
from pathlib import Path
import sys
import uuid

from compare import ExperimentError, require
from s3_boundary import client, promise, put_output, read_object, verify_payload, verify_task_input


def work(config, payload, task, prefix, policy, pause):
    store = client(config)
    retained = promise(config["promise"], "promise.get", {"id": task})
    verify_task_input(retained, payload)
    if retained["state"] == "resolved":
        receipt = json.loads(retained["value"]["data"])
        verify_payload(read_object(store, config["bucket"], receipt["key"]), payload)
        print(json.dumps({"event": "completed", "outcome": "already_completed",
                          "completion": "resolved", "key": receipt["key"]}), flush=True)
        return
    require("pending stage before execution", retained["state"], "pending")
    key = prefix + ("result.json" if policy == "idempotent" else f"{uuid.uuid4()}.json")
    receipt = put_output(store, config["bucket"], key, payload, policy == "idempotent")
    print(json.dumps({"event": "effect_committed", **receipt}), flush=True)
    if pause:
        # Parent leaves stdin open and kills this worker after observing the
        # receipt. No Promise completion has been submitted at this boundary.
        sys.stdin.readline()
        raise ExperimentError("crash-boundary worker resumed without its requested SIGKILL")
    resolved = promise(config["promise"], "promise.settle", {
        "id": task, "state": "resolved", "value": {"data": json.dumps(receipt)},
    })
    require("durable stage completion", resolved["state"], "resolved")
    print(json.dumps({"event": "completed", "completion": "resolved", **receipt}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--payload", type=Path, required=True)
    parser.add_argument("--task", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--policy", choices=("baseline", "idempotent"), required=True)
    parser.add_argument("--pause-after-effect", action="store_true")
    args = parser.parse_args()
    work(json.loads(args.config.read_text()), args.payload.read_bytes(), args.task,
         args.prefix, args.policy, args.pause_after_effect)


if __name__ == "__main__":
    main()
