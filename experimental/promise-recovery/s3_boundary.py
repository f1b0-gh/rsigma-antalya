"""Real S3 and Promise operations used by the disposable single-worker fixture."""

import hashlib
import os

from compare import PayloadConflict, request, require


def private_file(path, text):
    with open(path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)) as output:
        output.write(text)


def verify_task_input(retained, payload):
    require("stage input bound to Promise", retained.get("param", {}).get("data"),
            hashlib.sha256(payload).hexdigest())


def verify_payload(actual, expected):
    if actual != expected:
        raise PayloadConflict("retained S3 payload differs from the required stage output")


def classify_effects(payloads, expected):
    for payload in payloads:
        verify_payload(payload, expected)
    if not payloads:
        return "lost"
    return "already_completed" if len(payloads) == 1 else "repeated"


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
    status, body = request(base, "/", {
        "kind": kind, "head": {"corrId": "s3-boundary", "version": "2026-04-01"},
        "data": data,
    })
    require(f"{kind} HTTP", status, 200)
    require(f"{kind} protocol", body["head"]["status"], 200)
    return body["data"]["promise"]


def read_object(store, bucket, key):
    response = store.get_object(Bucket=bucket, Key=key)
    with response["Body"] as body:
        return body.read()


def retained_effects(store, bucket, prefix):
    keys = []
    for page in store.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(row["Key"] for row in page.get("Contents", []))
    return [(key, read_object(store, bucket, key)) for key in sorted(keys)]


def put_output(store, bucket, key, payload, conditional):
    from botocore.exceptions import ClientError

    digest = hashlib.sha256(payload).hexdigest()
    outcome = "executed"
    # boto3 1.34.46 predates the modeled IfNoneMatch PutObject argument. This
    # before-sign hook adds the standard S3 header before SigV4 signs it.
    def condition(request, **_):
        request.headers["If-None-Match"] = "*"
    if conditional:
        store.meta.events.register("before-sign.s3.PutObject", condition, unique_id="fixture-cas")
    try:
        try:
            store.put_object(Bucket=bucket, Key=key, Body=payload,
                             Metadata={"sha256": digest}, ContentType="application/json")
        except ClientError as error:
            if not conditional or error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
            outcome = "already_completed"
    finally:
        if conditional:
            store.meta.events.unregister("before-sign.s3.PutObject", unique_id="fixture-cas")
    # Independent HEAD and GET confirm both persisted metadata and exact bytes.
    head = store.head_object(Bucket=bucket, Key=key)
    require("S3 retained content length", head["ContentLength"], len(payload))
    require("S3 retained content digest", head["Metadata"].get("sha256"), digest)
    verify_payload(read_object(store, bucket, key), payload)
    return {"key": key, "sha256": digest, "outcome": outcome}
