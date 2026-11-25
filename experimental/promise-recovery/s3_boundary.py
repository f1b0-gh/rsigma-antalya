"""Real S3 and Promise operations used by the disposable single-worker fixture."""

import os

from compare import PayloadConflict, ResponseDecodeError, request, require
from contracts import LostEffect, metadata, recovery_state, sha256
from failure_support import Operation, annotate, record, scope


def private_file(path, text):
    with open(path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)) as output:
        output.write(text)


def verify_payload(actual, expected):
    if actual != expected:
        raise PayloadConflict("retained S3 payload differs from the required stage output")


def classify_effects(payloads, expected, promise_state="pending"):
    for payload in payloads:
        verify_payload(payload, expected)
    return recovery_state(promise_state, len(payloads))


def client(config):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3", endpoint_url=config["endpoint"], region_name="us-east-1",
        aws_access_key_id=config["access_key"], aws_secret_access_key=config["secret_key"],
        config=Config(signature_version="s3v4", connect_timeout=2, read_timeout=10,
                      retries={"max_attempts": 0}, proxies={}, s3={"addressing_style": "path"}),
    )


def promise(base, kind, data):
    operation = Operation.READ if kind == "promise.get" else Operation.WRITE
    with scope(stage=kind, occurrence_id=data.get("id"), operation=operation):
        status, body = request(base, "/", {
            "kind": kind, "head": {"corrId": "s3-boundary", "version": "2026-04-01"},
            "data": data,
        }, operation=operation)
        try:
            require(f"{kind} HTTP", status, 200)
            require(f"{kind} protocol", body["head"]["status"], 200)
            retained = body["data"]["promise"]
        except (KeyError, TypeError) as error:
            raise ResponseDecodeError("invalid Promise response envelope") from error
        if not isinstance(retained, dict):
            raise ResponseDecodeError("invalid Promise record in response")
        return retained


def read_object(store, bucket, key):
    with scope(stage="s3.get", object_ref=f"s3://{bucket}/{key}", operation=Operation.READ):
        response = store.get_object(Bucket=bucket, Key=key)
        with response["Body"] as body:
            return body.read()


def retained_effects(store, bucket, prefix):
    keys = []
    for page in store.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(row["Key"] for row in page.get("Contents", []))
    return [(key, read_object(store, bucket, key)) for key in sorted(keys)]


def verify_object(store, bucket, key, payload, binding, resolved=False):
    from botocore.exceptions import ClientError

    try:
        with scope(stage="s3.verify.metadata", object_ref=f"s3://{bucket}/{key}", operation=Operation.READ):
            head = store.head_object(Bucket=bucket, Key=key)
            require("S3 retained content length", head["ContentLength"], len(payload))
            require("S3 retained identity metadata", head["Metadata"], metadata(binding))
        data = read_object(store, bucket, key)
    except ClientError as error:
        if resolved and error.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
            failure = LostEffect("resolved completion refers to a missing S3 effect")
            annotate(failure, stage="s3.recover.completed", object_ref=f"s3://{bucket}/{key}",
                     operation=Operation.READ)
            raise failure from error
        raise
    with scope(stage="s3.verify.payload", object_ref=f"s3://{bucket}/{key}", operation=Operation.READ):
        require("S3 retained output digest", sha256(data), binding["output_sha256"])
        verify_payload(data, payload)


def put_output(store, bucket, key, payload, binding, conditional):
    from botocore.exceptions import ClientError

    outcome = "executed"
    precondition_status = None
    conditional_error = None
    # boto3 1.34.46 predates the modeled IfNoneMatch PutObject argument. This
    # before-sign hook adds the standard S3 header before SigV4 signs it.
    def condition(request, **_):
        request.headers["If-None-Match"] = "*"
    if conditional:
        store.meta.events.register("before-sign.s3.PutObject", condition, unique_id="fixture-cas")
    try:
        try:
            with scope(stage="s3.put", object_ref=f"s3://{bucket}/{key}", operation=Operation.WRITE):
                store.put_object(Bucket=bucket, Key=key, Body=payload,
                                 Metadata=metadata(binding), ContentType="application/json")
        except ClientError as error:
            if not conditional or error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
            outcome = "already_completed"
            precondition_status = 412
            conditional_error = error
    finally:
        if conditional:
            store.meta.events.unregister("before-sign.s3.PutObject", unique_id="fixture-cas")
    # Emit the actual precondition refusal before identity checks, so a failed
    # worker's transcript proves it saw 412 rather than merely failing locally.
    if precondition_status is not None:
        import json
        print(json.dumps({"event": "conditional_put_refused", "status": precondition_status,
                          "key": key, "failure": record(conditional_error)}), flush=True)
    try:
        verify_object(store, bucket, key, payload, binding)
    except BaseException as error:
        if conditional_error is not None and error.__cause__ is None:
            raise error from conditional_error
        raise
    return outcome
