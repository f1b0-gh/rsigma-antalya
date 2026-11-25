"""Bound S3 inputs for the fixture's JSON transformation workers."""

import json

from compare import require
from contracts import ContractError, canonical, nonempty, sha256, shape, validate_binding
from failure_support import Operation, scope
from s3_boundary import read_object


class StageDecodeError(ContractError):
    """A retained input cannot be decoded as the declared JSON record stream."""
    failure_kind = "schema"


def make_plan(bucket, key, output_bucket, transform):
    plan = {"format": "s3-stage-plan/1", "input": {"bucket": bucket, "key": key},
            "output_bucket": output_bucket, "transform": transform}
    validate_plan(plan)
    return plan


def validate_plan(plan):
    shape(plan, "format input output_bucket transform", "S3 stage plan")
    require("S3 stage plan schema", plan["format"], "s3-stage-plan/1")
    shape(plan["input"], "bucket key", "S3 stage input")
    for value in (plan["input"]["bucket"], plan["input"]["key"], plan["output_bucket"]):
        nonempty(value, "S3 location")
    if plan["input"]["bucket"] == plan["output_bucket"]:
        raise ContractError("fixture stages require distinct input and output buckets")
    if plan["transform"] not in ("ndjson-to-array", "single-alert-json"):
        raise ContractError("unsupported S3 fixture transform")


def load_output(store, output_bucket, plan, binding):
    validate_plan(plan)
    validate_binding(binding)
    require("bound S3 stage plan", sha256(canonical(plan)), binding["work"]["plan_sha256"])
    require("bound S3 output bucket", output_bucket, plan["output_bucket"])
    source = plan["input"]
    with scope(stage="worker.input", object_ref=f"s3://{source['bucket']}/{source['key']}", operation=Operation.READ):
        data = read_object(store, source["bucket"], source["key"])
        require("bound S3 input digest", sha256(data), binding["work"]["input_sha256"])
        try:
            rows = [json.loads(line) for line in data.decode("utf-8").splitlines() if line.strip()]
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise StageDecodeError("invalid S3 input JSON record stream") from error
        if any(not isinstance(row, dict) for row in rows):
            raise StageDecodeError("S3 input records must be JSON objects")
        if plan["transform"] == "single-alert-json":
            require("single alert input record count", len(rows), 1)
            value = rows[0]
        else:
            value = rows
        try:
            output = canonical(value)
        except ValueError as error:
            raise StageDecodeError("S3 input contains nonfinite JSON numbers") from error
        require("bound S3 transformed output", sha256(output), binding["output_sha256"])
        return output
