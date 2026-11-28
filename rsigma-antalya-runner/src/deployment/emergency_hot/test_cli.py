"""Run against the built example. The live test uses the disposable Antalya fixture."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
import uuid

HERE = Path(__file__).resolve().parent
BIN = HERE.parents[2] / "target/debug/examples/emergency_hot"
CONTRACT = HERE / "contract.json"
RULE = HERE / "emergency-sudoers.yml"
RULE_ID = "1a23b83f-c92e-43a6-89cc-695973b836af"
ORIGINAL = b' { "tenant":"forged", "cmd":"cat /etc/sudoers", "action":"exec" }\n'


class EmergencyHot(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.dir = Path(self.temp.name)
        self.stream = {
            "tenant": "tenant-a", "source": "host-a", "time_basis": "source",
            "mapping_sha256": "a" * 64, "schema_sha256": "b" * 64,
            "implementation_sha256": "c" * 64,
        }
        self.request = {
            "deployment": {"tenant": "tenant-a", "stream": "triage", "rule_id": RULE_ID,
                           "compiler": list(hashlib.sha256(BIN.read_bytes()).digest()), "release": "fixture", "origin": 0,
                           "cadence": 10, "allowed_lateness": 0, "page_limit": 1},
            "coverage": {"stream": self.stream, "database": "emergency_fixture",
                         "table_uuid": str(uuid.uuid4()), "from_us": 0, "to_us": 20,
                         "contract_id": self.invoke("contract-id", CONTRACT).stdout.decode().strip()},
            "from_us": 0, "to_us": 10,
        }

    def file(self, name, data):
        path = self.dir / name
        path.write_text(json.dumps(data))
        return path

    def invoke(self, *args, data=b"", check=True, env=None):
        return subprocess.run([BIN, *args], input=data, capture_output=True, check=check, env=env)

    def row(self, raw=ORIGINAL, event="offset-5", time=5, stream=None, check=True):
        envelope = {"event_id": event, "raw_ref": "archive/" + event, "ingested_at_us": 15,
                    "event_time_us": time}
        return self.invoke("row", CONTRACT, self.file("stream", stream or self.stream),
                           self.file("envelope", envelope), data=raw, check=check)

    def refused(self, result, code, status=2):
        self.assertEqual(result.returncode, status, result.stderr)
        self.assertEqual(result.stdout, b"")
        error = json.loads(result.stderr)
        self.assertEqual(error["code"], code, error)
        return error

    def plan(self, rule=RULE, check=True):
        return self.invoke("plan", CONTRACT, rule, self.file("request", self.request), check=check)

    def test_original_projection_and_clock(self):
        row = json.loads(self.row().stdout)
        self.assertEqual(row["payload"].encode(), ORIGINAL)
        self.assertEqual(row["tenant"], "tenant-a")
        self.assertEqual(json.loads(row["rule_payload"]), {"action": "exec", "cmd": "cat /etc/sudoers"})
        for raw, expected in [(b'{}', {}), (b'{"cmd":null}', {"cmd": None}),
                              (b'{"cmd":""}', {"cmd": ""})]:
            self.assertEqual(json.loads(json.loads(self.row(raw).stdout)["rule_payload"]), expected)
        fallback = dict(self.stream, time_basis="ingestion")
        row = json.loads(self.row(time=None, stream=fallback).stdout)
        self.assertEqual((row["time_basis"], row["event_time_us"]), ("ingestion", 15))
        for raw in [b'[]', b'{', b'{"cmd":"ok","cmd":"bad"}', b'{"cmd":4}',
                    b'{"unused":18446744073709551616}', b' ' * (1024 * 1024) + b'{}']:
            rejected = self.row(raw, check=False)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertEqual(rejected.stdout, b'')
        self.refused(self.row(time=None, check=False), "invalid_envelope")

    def test_unavailable_input_keeps_the_cause(self):
        missing = str(self.dir / "missing.json")
        diagnostic = self.refused(self.invoke("contract-id", missing, check=False), "input_unavailable", status=1)
        self.assertIn(missing, diagnostic["message"])
        self.assertTrue(diagnostic["causes"])

    def test_qualification_and_coverage(self):
        plan = json.loads(self.plan().stdout)
        self.assertEqual(plan["qualification"]["rules"][0]["rule"], RULE_ID)
        self.assertEqual(plan["rule_bundle_sha256"], hashlib.sha256(RULE.read_bytes()).hexdigest())
        wrong = self.dir / "wrong.yml"
        wrong.write_text(RULE.read_text().replace("cmd|contains", "process.command_line|contains"))
        blocked = self.plan(wrong, check=False)
        report = self.refused(blocked, "rule_incompatible")["qualification"]
        self.assertIn({"code": "field_unmapped", "field": "process.command_line"},
                      report["rules"][0]["issues"])
        for name, value, code in [("to_us", 9, "coverage_incomplete"),
                                  ("contract_id", "f" * 64, "contract_mismatch")]:
            with self.subTest(name=name):
                old = self.request["coverage"][name]
                self.request["coverage"][name] = value
                self.refused(self.plan(check=False), code)
                self.request["coverage"][name] = old
        self.stream["tenant"] = "tenant-b"
        self.refused(self.plan(check=False), "tenant_mismatch")
        self.request["deployment"]["compiler"] = [42] * 32
        self.refused(self.plan(check=False), "compiler_mismatch")

    @unittest.skipUnless(os.environ.get("ANTALYA_TEST_CONTAINER"), "requires disposable Antalya")
    def test_verified_matches_and_replay(self):
        client = ["docker", "exec", "-i", os.environ["ANTALYA_TEST_CONTAINER"], "clickhouse-client"]

        def sql(query, data=b""):
            return subprocess.run([*client, "-q", query], input=data, capture_output=True,
                                  check=True).stdout.strip()

        database = "emergency_" + uuid.uuid4().hex
        self.request["coverage"]["database"] = database
        sql("CREATE DATABASE " + database)
        self.addCleanup(subprocess.run, [*client, "-q", "DROP DATABASE " + database], check=True)
        client += ["--database", database]
        sql((HERE / "schema.sql").read_text())
        self.request["coverage"]["table_uuid"] = sql(
            "SELECT toString(uuid) FROM system.tables WHERE database=currentDatabase() "
            "AND name='emergency_logs'").decode()
        rows = [self.row(event="lower", time=0), self.row(event="upper-1", time=9),
                self.row(event="stop", time=10), self.row(event="before", time=-1),
                self.row(event="foreign", stream=dict(self.stream, tenant="tenant-b")),
                self.row(event="foreign-src", stream=dict(self.stream, source="host-b")),
                self.row(event="other-generation", stream=dict(self.stream, mapping_sha256="d" * 64)),
                self.row(event="clock", time=None, stream=dict(self.stream, time_basis="ingestion")),
                self.row(b'{"action":"exec","cmd":"ls"}', "negative"), self.row(b'{"action":"exec"}', "missing"),
                self.row(b'{"action":"exec","cmd":null}', "null"), self.row(b'{"action":"exec","cmd":""}', "empty")]
        sql((HERE / "insert.sql").read_text(), b"".join(row.stdout for row in rows))
        self.assertEqual(sql("SELECT hex(payload) FROM emergency_logs WHERE event_id='lower'"),
                         ORIGINAL.hex().upper().encode())
        env = dict(os.environ, ANTALYA_URL=os.environ["ANTALYA_TEST_URL"],
                   ANTALYA_TOKEN=os.environ["ANTALYA_TEST_TOKEN"], ANTALYA_PRINCIPAL="fixture",
                   ANTALYA_RECEIPT="emergency-hot-fixture")

        def scan(plan, check=True, rule=RULE, launch=env):
            return self.invoke("scan", CONTRACT, rule, self.file("request", self.request),
                               data=plan, env=launch, check=check)

        plan = self.plan().stdout
        result = json.loads(scan(plan).stdout)
        self.assertEqual(sorted(result["event_ids"]), ["lower", "upper-1"])
        self.assertEqual(result["plan"], json.loads(plan))
        # A sibling correlation extends the physical scan into history. Emit only this interval.
        mixed = self.dir / "mixed.yml"
        mixed.write_text(RULE.read_text() + "\n---\ntitle: Count\nid: count\ncorrelation:\n"
                         "  type: event_count\n  timespan: 1s\n  rules: [" + RULE_ID + "]\n"
                         "  condition: {gte: 2}\n")
        self.request["coverage"]["from_us"] = -1_000_000
        mixed_result = json.loads(scan(self.plan(mixed).stdout, rule=mixed).stdout)
        self.assertEqual(sorted(mixed_result["event_ids"]), ["lower", "upper-1"])
        self.assertEqual(mixed_result["completion"]["result_rows"], 3)
        self.request["coverage"]["from_us"] = 0
        self.refused(self.plan(mixed, check=False), "coverage_incomplete")
        self.request.update(from_us=10, to_us=20)
        self.refused(scan(plan, check=False), "plan_mismatch")
        self.stream["source"] = "missing"
        self.assertEqual(json.loads(scan(self.plan().stdout).stdout)["event_ids"], [])
        unavailable = dict(env, ANTALYA_URL="http://127.0.0.1:1/")
        self.refused(scan(self.plan().stdout, check=False, launch=unavailable),
                     "source_check_failed", status=1)
        self.request["coverage"]["table_uuid"] = str(uuid.uuid4())
        drift = scan(self.plan().stdout, check=False)
        self.refused(drift, "source_changed")


if __name__ == "__main__":
    unittest.main()
