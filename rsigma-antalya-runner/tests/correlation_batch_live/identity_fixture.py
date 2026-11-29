"""Run the snapshot identity test inside the owned bearer and Iceberg fixtures.

The Python interpreter needs boto3, pyarrow and pyiceberg 0.10. Set
RSIGMA_CORRELATION_BENCH_ROWS before starting iceberg_fixture.py, then pass
this script the correlation_batch_live test binary and its libtest arguments.
"""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from time import monotonic_ns
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import DataFileContent, FileFormat, ManifestContent, ManifestEntryStatus


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=120).strip()


def services():
    ch = os.environ["ANTALYA_TEST_CONTAINER"]
    if not re.fullmatch(r"antalya-rs-[0-9a-f]{12}", ch):
        raise ValueError("Expected owned bearer fixture")
    info = json.loads(docker("inspect", ch))[0]
    network, = (n for n in info["NetworkSettings"]["Networks"]
                if re.fullmatch(r"rsigma-ice-[0-9a-f]{12}", n))
    ip = json.loads(docker("inspect", network + "-s3"))[0]["NetworkSettings"]["Networks"][network]["IPAddress"]
    url = f"http://{ip}:9000"
    props = {"s3.endpoint": url, "s3.region": "us-east-1",
             "s3.access-key-id": "rsigmaprobe", "s3.secret-access-key": "rsigmaprobe-secret",
             "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"}
    catalog = RestCatalog("fixture", uri=os.environ["RSIGMA_ICEBERG_CATALOG_URL"].split("/v1/")[0],
                          token=os.environ["RSIGMA_ICEBERG_CATALOG_TOKEN"], **props)
    store = boto3.client("s3", endpoint_url=url, region_name=props["s3.region"],
                         aws_access_key_id=props["s3.access-key-id"],
                         aws_secret_access_key=props["s3.secret-access-key"],
                         config=Config(proxies={}))
    return ch, catalog, props, store


def row(value=0):
    return {"event_id": "00000000", "ts": 100_000_000, "tenant": "a",
            "E": "attack", "User": "g000000", "Value": value}


def append(table, props, rows):
    table.io = PyArrowFileIO(props)
    table.append(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()))


def inventory(table, props):
    table.io = PyArrowFileIO(props)
    snapshot = table.current_snapshot()
    paths = {table.metadata_location, snapshot.manifest_list}
    rows = 0
    for manifest in snapshot.manifests(table.io):
        if manifest.content != ManifestContent.DATA:
            raise ValueError("Expected delete-free data manifests")
        paths.add(manifest.manifest_path)
        for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False):
            if entry.status not in (ManifestEntryStatus.ADDED, ManifestEntryStatus.EXISTING):
                raise ValueError("Unexpected removed entry in qualification fixture")
            data = entry.data_file
            if data.content != DataFileContent.DATA or data.file_format != FileFormat.PARQUET:
                raise ValueError("Expected live Parquet data")
            if data.file_path in paths:
                raise ValueError("Duplicate fixture file")
            paths.add(data.file_path)
            rows += data.record_count
    for path in paths:
        parsed = urlsplit(path)
        if (parsed.scheme, parsed.netloc) != ("s3", "warehouse"):
            raise ValueError("Unexpected object store in manifest")
    return {"rows": rows, "paths": sorted(paths), "snapshot": snapshot.snapshot_id,
            "source_uuid": str(table.metadata.table_uuid), "metadata": table.metadata_location}


def freeze(store, objects):
    bucket = "warehouse"
    actions = ["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:AbortMultipartUpload"]
    keys = [uri.removeprefix("s3://warehouse/") for uri in sorted(objects)]
    policy = {"Version": "2012-10-17", "Statement": [{"Effect": "Deny", "Principal": "*",
              "Action": actions, "Resource": ["arn:aws:s3:::warehouse/" + key for key in keys]}]}
    store.put_bucket_policy(Bucket=bucket, Policy=json.dumps(policy))
    # Exercise both refusals on an owned object with its original bytes.
    key = next(k for k in keys if k.endswith(".metadata.json"))
    content = store.get_object(Bucket=bucket, Key=key)["Body"].read()
    for op, args in [(store.put_object, {"Body": content}), (store.delete_object, {})]:
        try:
            op(Bucket=bucket, Key=key, **args)
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "AccessDenied":
                raise
        else:
            raise RuntimeError("Object-store retention failed")


def main():
    ch, catalog, props, store = services()
    name = "correlation_bench"
    main_table = catalog.load_table(("logs", name))
    if sys.argv[1:] == ["--advance"]:
        append(main_table, props, [row()])
        return 0

    start = monotonic_ns()
    tables = {name: main_table}
    for label, rows in [("identity_identical", [row(), row()]),
                        ("identity_conflict", [row(), row(1)]),
                        ("identity_empty", [dict(row(), event_id="")])]:
        table = catalog.create_table(("logs", label), schema=main_table.schema())
        append(table, props, rows)
        tables[label] = table
    if os.environ.get("RSIGMA_ICEBERG_WILDCARD") == "1":
        label = "identity_wildcard"
        table = catalog.create_table(("logs", label), schema=main_table.schema())
        for batch in [
            [("a1", "absent")],
            [("b1", "NEEDLE"), ("b2", "Needle"), ("b3", "absent")],
            [("c1", "雪/needle"), ("c2", "雪")],
        ]:
            append(table, props, [dict(row(), event_id=event_id, E=value) for event_id, value in batch])
        tables[label] = table
    guard_start = monotonic_ns()
    records = {}
    for principal in ["team_dmz", "fixture"]:
        docker("exec", ch, "clickhouse-client", "--query", f"ALTER USER {principal} SETTINGS "
               "max_threads=2, max_memory_usage=536870912, log_queries=1, log_query_settings=1")
    for label, table in tables.items():
        records[label] = inventory(table, props)
        if label == "identity_wildcard":
            records[label]["field_id"] = table.schema().find_field("E").field_id
            records[label]["sequence_number"] = table.current_snapshot().sequence_number
        with table.io.new_input(table.metadata_location).open() as source:
            records[label]["observation"] = {"metadata-location": table.metadata_location,
                                             "metadata": json.load(source)}
        # The fixture is the only DDL/named-collection writer for these handles.
        uri = table.location().replace("s3://warehouse/", "http://rustfs:9000/warehouse/")
        docker("exec", ch, "clickhouse-client", "--query",
               f"CREATE NAMED COLLECTION fixture_{label} AS url='{uri}', "
               "access_key_id='rsigmaprobe', secret_access_key='rsigmaprobe-secret'")
    freeze(store, {p for record in records.values() for p in record["paths"]})
    # Re-read the immutable closure and its row totals under the installed fence.
    for label in records:
        protected = inventory(catalog.load_table(("logs", label)), props)
        if any(records[label][k] != value for k, value in protected.items()):
            raise ValueError("Protected snapshot changed during acquisition")
    guard_ns = monotonic_ns() - guard_start
    with tempfile.TemporaryDirectory(prefix="identity-", dir=Path(os.environ["RSIGMA_ICEBERG_METADATA"]).parent) as tmp:
        path = Path(tmp) / "retention.json"
        path.write_text(json.dumps({"tables": records, "setup_ns": monotonic_ns() - start, "guard_ns": guard_ns}))
        env = dict(os.environ, RSIGMA_IDENTITY_RETENTION=str(path), RSIGMA_IDENTITY_PYTHON=sys.executable)
        return subprocess.run(sys.argv[1:], env=env, check=False).returncode


if __name__ == "__main__":
    sys.exit(main())
