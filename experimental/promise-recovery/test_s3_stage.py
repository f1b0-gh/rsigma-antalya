"""S3 stage plans bind input location, content and output destination."""

import io
import contextlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from compare import ExperimentError
from contracts import canonical, effect_id, make_binding, make_work, sha256, work_id
from failure_support import record
import s3_stage
import s3_worker


class Store:
    def __init__(self, payload):
        self.payload, self.reads = payload, []

    def get_object(self, **location):
        self.reads.append(location)
        return {"Body": io.BytesIO(self.payload)}


def fixture(payload=b'{"source_id":"one"}\n', transform="ndjson-to-array"):
    plan = s3_stage.make_plan("inputs", "batch.ndjson", "outputs", transform)
    work = make_work(payload, "fixture-json/2", b"rules", plan,
                     {"clock": "event_time", "field": "timestamp", "unit": "unix_seconds",
                      "start": 0, "end": 10, "bounds": "closed"})
    binding = make_binding(work, "artifact", "batch", b'[{"source_id":"one"}]')
    return plan, binding


class StageTests(unittest.TestCase):
    def test_input_is_read_from_the_bound_bucket_and_transformed(self):
        store = Store(b'{"source_id":"one"}\n')
        plan, binding = fixture()
        self.assertEqual(s3_stage.load_output(store, "outputs", plan, binding),
                         b'[{"source_id":"one"}]')
        self.assertEqual(store.reads, [{"Bucket": "inputs", "Key": "batch.ndjson"}])

    def test_wrong_input_bytes_are_refused(self):
        plan, binding = fixture()
        with self.assertRaises(ExperimentError):
            s3_stage.load_output(Store(b'{"source_id":"other"}\n'), "outputs", plan, binding)

    def test_input_location_and_destination_cannot_be_substituted(self):
        plan, binding = fixture()
        for changed, destination in ((dict(plan, input={"bucket": "other", "key": "batch.ndjson"}), "outputs"),
                                     (plan, "other-output")):
            store = Store(b'{"source_id":"one"}\n')
            with self.subTest(plan=changed, destination=destination), self.assertRaises(ExperimentError):
                s3_stage.load_output(store, destination, changed, binding)
            self.assertEqual(store.reads, [])

    def test_decode_error_retains_its_cause(self):
        payload = b'{broken}\n'
        plan, binding = fixture(payload)
        with self.assertRaises(s3_stage.StageDecodeError) as failure:
            s3_stage.load_output(Store(payload), "outputs", plan, binding)
        self.assertIsNotNone(failure.exception.__cause__)
        failure_record = record(failure.exception)
        self.assertEqual(failure_record["code"], "schema")
        self.assertEqual(failure_record["object_ref"], "s3://inputs/batch.ndjson")

    def test_single_alert_refuses_zero_or_multiple_records(self):
        for payload in (b"", b'{}\n{}\n'):
            plan, binding = fixture(payload, "single-alert-json")
            with self.subTest(payload=payload), self.assertRaises(ExperimentError):
                s3_stage.load_output(Store(payload), "outputs", plan, binding)

    def test_single_alert_binds_exact_input_bytes(self):
        payload = b'{"rule_id":"rule"}\n'
        plan, binding = fixture(payload, "single-alert-json")
        output = canonical({"rule_id": "rule"})
        binding = make_binding(binding["work"], "alert", "rule", output)
        self.assertEqual(s3_stage.load_output(Store(payload), "outputs", plan, binding), output)
        self.assertEqual(binding["work"]["input_sha256"], sha256(payload))

    def test_invalid_shapes_and_numbers_retain_schema_failure_location(self):
        for payload in (b'[]\n', b'{"x":NaN}\n', b'{"x":1e400}\n'):
            plan, binding = fixture(payload)
            with self.subTest(payload=payload), self.assertRaises(s3_stage.StageDecodeError) as failure:
                s3_stage.load_output(Store(payload), "outputs", plan, binding)
            captured = record(failure.exception)
            self.assertEqual(captured["code"], "schema")
            self.assertEqual(captured["stage"], "worker.input")
            self.assertEqual(captured["object_ref"], "s3://inputs/batch.ndjson")

    def test_worker_records_work_identity_before_input_failure(self):
        plan, binding = fixture(b'{broken}\n')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, value in (("config", {"bucket": "outputs"}), ("plan", plan), ("binding", binding)):
                (root / name).write_bytes(canonical(value))
            args = ["s3_worker", "--config", str(root / "config"), "--plan", str(root / "plan"),
                    "--binding", str(root / "binding"), "--task", "task", "--prefix", "out/", "--policy", "idempotent"]
            output = io.StringIO()
            with patch("sys.argv", args), patch("s3_worker.client", return_value=Store(b'{broken}\n')), contextlib.redirect_stdout(output):
                self.assertEqual(s3_worker.main(), 2)
            captured = json.loads(output.getvalue())["failure"]
            self.assertEqual(captured["work_id"], work_id(binding["work"]))
            self.assertEqual(captured["effect_id"], effect_id(binding))


if __name__ == "__main__":
    unittest.main()
