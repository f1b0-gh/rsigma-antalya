#!/usr/bin/env python3
"""Qualify a PostgreSQL-governed site exception on verified Zeek inputs and real destinations."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path

from build import executable, private_parent

HERE = Path(__file__).resolve().parent
RSIGMA = HERE.parents[1]
SIBLINGS = RSIGMA.parent
LIVE = SIBLINGS / "pipelinr/crates/pipelinr-continuous-lo"
RULE = "49f487da-7466-4025-9ee0-55ac847e418c"
MANAGER = "00000000-0000-0000-0000-000000000001"
HUMAN = "00000000-0000-0000-0000-000000000002"
SCOPE = ["alice", "fixture", "zeek"]
TOOL_ROLES = ("normalizr", "store", "live", "native")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def save(path, value):
    path.write_bytes(encoded(value))
    return path


def run(*args, **kwargs):
    return subprocess.run([str(v) for v in args], check=True, capture_output=True, **kwargs).stdout


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


class Campaign:
    def __init__(self, args):
        self.args = args
        self.root = Path(os.environ["CONTINUOUS_TEST_ROOT"])
        self.report = {"destination": args.destination, "inputs": {}, "revisions": [], "refusals": []}
        self.report["activations"] = {}
        self.report["images"] = json.loads(os.environ["CONTINUOUS_FIXTURE_IMAGES"])
        self.report["antalya_version"] = os.environ["ANTALYA_TEST_VERSION"]
        if args.destination == "elasticsearch":
            self.report["elasticsearch_resources"] = json.loads(os.environ["CONTINUOUS_ES_RESOURCES"])
        self.stage = "initialize"
        self.generation = 0
        self.desired = 0
        self.engine_results = {}
        self.sites = {}
        self.commit = None
        self.contexts = {}

    def worker(self, action, name="", engine="sql", observation=None, package_sha256=None):
        self.stage = f"{engine} {action} {name}".strip()
        if engine == "native":
            return json.loads(
                run(self.tools["native"], action, self.root, *([package_sha256] if package_sha256 else []))
            )
        activation = self.report["activations"].get(name)
        request = {
            "action": action,
            "name": name,
            "installed": activation is not None,
            "observation": observation,
            "package_sha256": package_sha256,
        }
        save(self.root / "request.json", request)
        response = self.root / "response.json"
        response.unlink(missing_ok=True)
        result = subprocess.run(
            [self.tools["live"], "--exact", "lifecycle::governed_lifecycle", "--ignored", "--nocapture"],
            check=False,
            capture_output=True,
        )
        if result.returncode:
            sys.stderr.buffer.write(result.stdout + result.stderr)
            result.check_returncode()
        result = json.loads(response.read_bytes())
        if activation and action in ("evaluate", "expire", "recover"):
            require(
                all(
                    result[k] == activation["target_receipt"][k]
                    for k in ("package_sha256", "generation", "deployment", "source_sha256")
                ),
                "execution differs from the installed SQL activation",
            )
        return result

    def normalize(self, artifact_root):
        routes = {
            "version": 1,
            "revision": "lifecycle-1",
            "routes": [{"route": "collector-" + s, "site": s} for s in ("paris", "lyon")],
        }
        route_file = save(self.root / "routes.json", routes)
        self.report["route_config"] = routes
        input_path = (HERE / "conn.json").resolve(strict=True)
        source_name = f"file:{input_path}"
        input_sha256 = sha(input_path.read_bytes())
        self.report["normalization_input"] = {"source": source_name, "input_sha256": input_sha256}
        batch = None
        for site in ("paris", "lyon"):
            self.stage = "normalize and verify " + site
            route = "collector-" + site
            out = artifact_root / site
            run(
                self.tools["normalizr"],
                "normalize",
                "--input",
                input_path,
                "--format",
                "zeek-conn",
                "--output",
                out,
                "--site-config",
                route_file,
                "--route",
                route,
                "--audit",
            )
            (receipt_path,) = out.glob("[0-9a-f]" * 64 + "/receipt.json")
            obj = receipt_path.parent
            run(self.tools["normalizr"], "verify", "--object", obj)
            receipt = json.loads(receipt_path.read_bytes())
            raw = receipt["evidence"]["raw_receipt_id"]
            run(self.tools["normalizr"], "verify-raw", "--output", out, "--raw-id", raw)
            raw_bytes = (out / ".raw" / raw / "receipt.json").read_bytes()
            raw_receipt = json.loads(raw_bytes)
            require(
                all(r["input_sha256"] == input_sha256 and r["source"] == source_name
                    for r in (receipt, raw_receipt)),
                f"{site} normalization input differs from the captured source",
            )
            require(
                receipt["schema_id"] == "normalizr.windows-zeek/4"
                and (receipt["execution_mode"], receipt["engine"]) == ("audit", "polars")
                and (receipt["records"], receipt["accepted"]) == (3, 3)
                and (receipt["site"]["site"], receipt["site"]["route"]) == (site, route),
                "normalization",
            )
            self.sites[site] = receipt["id"]
            rows = [json.loads(v) for v in (obj / "events.ndjson").read_bytes().splitlines()]
            journal = [json.loads(v) for v in (obj / "outcomes.ndjson").read_bytes().splitlines()]
            source = {
                k: receipt[k]
                for k in (
                    "output_sha256",
                    "outcomes_sha256",
                    "layout_sha256",
                    "schema_id",
                    "schema_sha256",
                    "records",
                    "accepted",
                )
            }
            source.update(object_id=receipt["id"], receipt_sha256=sha(receipt_path.read_bytes()))
            require(
                [r["network"]["transport"] for r in rows] == ["udp", "udp", "tcp"]
                and rows[0] == rows[1]
                and all(r["ecspect"]["target"]["ingestion_site"]["id"] == site for r in rows),
                "site/control rows",
            )
            plan = {
                "format": "detectr.projection-plan/1",
                "id": "zeek",
                "revision": "1",
                "schema_id": source["schema_id"],
                "schema_sha256": source["schema_sha256"],
                "timestamp_policy": "exact_seconds",
                "profiles": [
                    {
                        "profile": "zeek/conn",
                        "logsource": {"product": "zeek", "category": "network_connection"},
                        "fields": [
                            {
                                "path": ["network", "transport"],
                                "field": "Transport",
                                "kind": "text",
                                "required": True,
                            }
                        ],
                    }
                ],
            }
            save(self.root / "projection.json", plan)
            for i, row in enumerate(journal):
                require(
                    row["ordinal"] == row["payload_row"] == i and row["profile"] == "zeek/conn",
                    "verified journal ordinals",
                )
            selected = [
                {"ordinal": row["ordinal"], "profile": row["profile"], "payload": rows[row["payload_row"]]}
                for row in journal
            ]
            document = save(
                self.root / "input.json",
                {
                    "format": "detectr.normalized-input/1",
                    "tenant": "alice",
                    "source": source,
                    "accepted_offset": 0,
                    "rows": selected,
                },
            )
            (self.root / "input.sha256").write_text(sha(document.read_bytes()))
            projected = self.worker("project", engine="native")
            if batch is None:
                batch = projected["batch"]
            else:
                batch["events"].extend(projected["batch"]["events"])
            self.report["inputs"][site] = {
                "projection_plan": plan,
                "receipt": receipt,
                "source": source,
                "projection": projected["receipt"],
                "normalized_rows": rows,
                "occurrences": journal,
                "raw_receipt": raw_receipt,
                "raw_receipt_sha256": sha(raw_bytes),
            }
        require(self.sites["paris"] != self.sites["lyon"], "route collision")
        save(self.root / "batch.json", batch)
        data = b"".join(
            encoded(
                {
                    "event_id": e["id"],
                    "ts": datetime.fromtimestamp(e["at"], UTC).strftime("%Y-%m-%d %H:%M:%S"),
                    "User": batch["tenant"],
                    "Transport": e["fields"]["Transport"],
                    "ecspect.target.ingestion_site.id": e["fields"]["ecspect.target.ingestion_site.id"],
                }
            )
            + b"\n"
            for e in batch["events"]
        )
        run(
            "docker",
            "exec",
            "-i",
            os.environ["ANTALYA_TEST_CONTAINER"],
            "clickhouse-client",
            "--query",
            "INSERT INTO continuous_lo_live.governed FORMAT JSONEachRow",
            input=data,
        )
        readback = run(
            "docker",
            "exec",
            os.environ["ANTALYA_TEST_CONTAINER"],
            "clickhouse-client",
            "--query",
            "SELECT event_id,toUnixTimestamp64Micro(ts) AS micros,Transport,User,"
            "`ecspect.target.ingestion_site.id` AS site FROM continuous_lo_live.governed "
            "ORDER BY event_id FORMAT JSONEachRow",
        )
        actual = [
            (r["event_id"], int(r["micros"]), r["Transport"], r["User"], r["site"])
            for r in map(json.loads, readback.splitlines())
        ]
        expected = [
            (
                e["id"],
                e["at"] * 1_000_000,
                e["fields"]["Transport"],
                batch["tenant"],
                e["fields"]["ecspect.target.ingestion_site.id"],
            )
            for e in batch["events"]
        ]
        require(actual == sorted(expected), "sealed SQL source differs from projected occurrence rows")
        oracle = {
            f"{object_id}:{ordinal}": (1_794_312_000_000_000, transport, "alice", site)
            for site, object_id in self.sites.items()
            for ordinal, transport in enumerate(("udp", "udp", "tcp"))
        }
        require(
            {event_id: fields for event_id, *fields in actual}
            == {event_id: list(fields) for event_id, fields in oracle.items()},
            "source fixture oracle",
        )
        self.report["sql_source_rows"] = {
            event_id: {
                "event_id": event_id,
                "ts_micros": ts,
                "Transport": transport,
                "User": user,
                "ecspect.target.ingestion_site.id": site,
            }
            for event_id, ts, transport, user, site in actual
        }
        self.report["sql_readback_sha256"] = sha(readback)
        self.report["flat_sql_rows_sha256"] = sha(data)
        self.report["native_batch"] = batch
        self.report["native_batch_sha256"] = sha((self.root / "batch.json").read_bytes())

    def store(self, *command, actor=MANAGER, refusal=None, raw=False):
        self.stage = "Lookout " + command[0]
        result = subprocess.run(
            [self.tools["store"], *[str(v) for v in command]],
            check=False,
            capture_output=True,
            env=dict(os.environ, LOOKOUT_REGISTRY_ACTOR=actor, TOKIO_WORKER_THREADS="1"),
        )
        if refusal:
            require(
                result.returncode == 1 and result.stderr.decode().strip() == refusal,
                (command[0], result.returncode, result.stderr.decode()),
            )
            self.report["refusals"].append({"command": command[0], "key": str(command[1]), "cause": refusal})
            return
        if result.returncode:
            sys.stderr.buffer.write(result.stderr)
            result.check_returncode()
        if raw or not result.stdout:
            return result.stdout
        return json.loads(result.stdout)

    def snapshot(self, seconds=180):
        snapshot = self.store("snapshot", *SCOPE, seconds)
        require(snapshot["generation"] == self.generation, "store generation")
        return snapshot

    def change(self, *cmd, actor=MANAGER):
        receipt = self.store(*cmd, actor=actor)
        self.generation += 1
        require(receipt == {"generation": self.generation}, ("CAS", receipt))
        return receipt

    def package(self, name, snapshot, engine):
        p = self.root / (name + ".json")
        snapshot_path = save(self.root / "snapshot.json", snapshot)
        run(
            sys.executable,
            RSIGMA / "scripts/registry.py",
            "--repo",
            self.root / "rules",
            "--commit",
            self.commit,
            "--scope",
            self.root / "scope.json",
            "--context",
            self.root / (engine + "-context.json"),
            "--snapshot",
            snapshot_path,
            "--output",
            p,
            "udp.yml",
        )
        return p

    def install(self, label, engine, path, *, probe_mismatch=False):
        previous = self.store("status", *SCOPE)["acknowledged"]
        desired = self.store("desire", label + "-desire", self.desired, path)
        self.desired += 1
        pin = sha(path.read_bytes())
        require(
            desired["generation"] == self.desired and desired["package"]["package_id"] == pin,
            "wrong desired deployment or package",
        )
        retained = self.store("retained", *SCOPE, pin, raw=True)
        require(retained == path.read_bytes(), "retained bytes differ from the builder")
        path = self.root / (label + "-retained.json")
        path.write_bytes(retained)
        (self.root / "current.json").write_bytes(retained)
        if probe_mismatch:
            refused = self.worker("refuse-context", engine="native", package_sha256=pin)
            pending = self.store("status", *SCOPE)
            require(
                refused == {"package_sha256": pin, "target": "native", "refusal": "RegistryContext"}
                and pending["desired"] == desired
                and pending["acknowledged"] == previous
                and previous is not None,
                "failed target activation changed the acknowledgement",
            )
            self.report["mismatched_target"] = {"refusal": refused, "prior_ack": previous, "pending": pending}
        receipt = self.worker("activate", label, engine, package_sha256=pin)
        metadata = desired["package"]
        require(
            receipt["target"] == engine
            and receipt["package_sha256"] == pin
            and receipt["generation"] == metadata["registry_generation"] == self.generation
            and receipt["lease"] == metadata["valid_until"],
            "target activation and exact desired bytes",
        )
        pending = self.store("status", *SCOPE)
        require(
            pending["acknowledged"] == previous and pending["desired"] == desired, "premature acknowledgement"
        )
        ack = self.store("ack", *SCOPE, label + "-ack", self.desired, pin)
        require(ack == desired, "acknowledgement differs from activated generation")
        self.report["activations"][label] = {
            "desired": desired,
            "target_receipt": receipt,
            "compiler_sha256": self.contexts[engine]["compiler"],
            "before_ack": pending,
            "ack": ack,
        }
        return path, ack

    def evaluate(self, name, path, mode, engine, revision, deliver=False):
        pin = sha(path.read_bytes())
        (self.root / "current.json").write_bytes(path.read_bytes())
        phases = []
        if deliver:
            for phase in ("stage", "lose-reply"):
                phases.append(self.worker(phase, name, engine, package_sha256=pin))
        normal = self.worker("recover" if deliver else "evaluate", name, engine, package_sha256=pin)
        for phase in phases:
            for key in ("work", "task_id", "query_id", "completion_sha256"):
                require(phase[key] == normal[key], ("cold recovery identity", key))
        expected = [
            (RULE, f"{self.sites[s]}:{i}")
            for s in ("paris", "lyon")
            if mode != "enforce" or s == "lyon"
            for i in range(2)
        ]
        observations = [(RULE, f"{self.sites['paris']}:{i}") for i in range(2)] if mode == "observe" else []
        if engine == "native":
            receipt = normal["result"]
            require(
                receipt["processed"] == 6
                and receipt["package_sha256"] == pin
                and all(
                    m["package_sha256"] == pin and m["batch_sha256"] == receipt["batch_sha256"]
                    for m in receipt["matches"]
                ),
                "native batch/package receipt",
            )
            actual = [(m["rule_id"], m["event_id"]) for m in receipt["matches"]]
            observed = [(o["rule_id"], o["event_id"]) for o in normal["observations"]]
            require(
                all(
                    o["revision"] == revision and o["exception_id"] == "maintenance"
                    for o in normal["observations"]
                ),
                "native observation identity",
            )
            candidate = None
        else:

            def identities(result, kind):
                output = []
                evidence = {}
                for alert in result["alerts"]:
                    payload = json.loads(alert["payload"])
                    event_id = payload["identity"]["event_id"]
                    require(
                        payload["identity"] == {"kind": "detection", "event_id": event_id}, "SQL hit identity"
                    )
                    row = self.report["sql_source_rows"][event_id]
                    require(
                        row["Transport"] == "udp"
                        and row["User"] == alert["tenant"]
                        and row["ts_micros"] == 1_794_312_000_000_000
                        and event_id
                        in [f"{self.sites[row['ecspect.target.ingestion_site.id']]}:{i}" for i in (0, 1)],
                        "SQL alert original evidence",
                    )
                    evidence[alert["id"]] = row
                    require(
                        payload["kind"] == kind
                        and alert["tenant"] == SCOPE[0]
                        and alert["id"] == payload["occurrence"]
                        and payload["registry"]["context"] == self.contexts[engine]
                        and payload["registry"]["scope"]
                        == {"tenant": "alice", "environment": "fixture", "pipeline": "zeek"},
                        "immutable SQL envelope",
                    )
                    if kind == "exception_observation":
                        require(
                            payload["registry"]["observation"]
                            == {"exception_id": "maintenance", "revision": revision},
                            "SQL observation identity",
                        )
                    output.append((payload["rule_id"], payload["identity"]["event_id"]))
                result["original_rows_by_occurrence"] = evidence
                return output

            actual = identities(normal, "detection_match")
            candidate = (
                self.worker("evaluate", name + "-candidate", engine, revision, pin) if observations else None
            )
            observed = identities(candidate, "exception_observation") if candidate else []
        require(
            sorted(actual) == sorted(expected) and sorted(observed) == sorted(observations),
            ("exact rule/event oracle", actual, expected, observed, observations),
        )
        require(
            normal["package_sha256"] == pin
            and normal["generation"] == json.loads(path.read_bytes())["snapshot"]["generation"],
            "result generation and original package digest",
        )
        return {
            "phases": phases,
            "normal": normal,
            "candidate": candidate,
            "identities": sorted(actual),
            "observations": sorted(observed),
        }

    def revision(self, revision, engine, mode, previous):
        label = f"{revision}-{engine}-{mode}"
        issued = self.snapshot()["issued_at"]
        draft = {
            "id": "maintenance",
            "revision": revision,
            "tenant": "alice",
            "rule_commit": self.commit,
            "rule_ids": [RULE],
            "filter_yaml": f"title: Paris\nlogsource: {{product: zeek, category: network_connection}}\nfilter:\n  rules: [{RULE}]\n  site: {{'site.id|cased': paris}}\n  condition: not site\n",
            "valid_from": issued - 1,
            "valid_until": issued + 600,
            "reason": "Paris UDP maintenance",
            "owner": "operations",
            "ticket": "FIXTURE-1",
            "mode": mode,
        }
        draft_path = save(self.root / "draft.json", draft)
        self.change("propose", label + "-propose", self.generation, draft_path)
        snapshot = self.snapshot()
        require(
            snapshot["exceptions"] == ([previous] if previous else []), "draft changed current approved set"
        )

        def approval(actor, refusal=None):
            args = ("approve", "alice", label + "-approve", self.generation, "maintenance", revision)
            if refusal:
                return self.store(*args, actor=actor, refusal=refusal)
            return self.change(*args, actor=actor)

        approval(HUMAN, "Registry operation conflicts")
        candidate = self.package(label + "-qualification", dict(snapshot, exceptions=[draft]), engine)
        self.store(
            "desire", label + "-premature", self.desired, candidate, refusal="Registry operation conflicts"
        )
        checked = self.evaluate(label + "-qualification", candidate, mode, engine, revision)
        context = self.contexts[engine]
        qualification = {
            "context": context,
            "report": {
                "tenant": "alice",
                "id": "maintenance",
                "revision": revision,
                "exception_sha256": sha(encoded(draft)),
                "candidate_package_sha256": sha(candidate.read_bytes()),
                "compiler_sha256": context["compiler"],
                "config_sha256": context["processing"],
            },
        }
        self.change(
            "qualify-proposal",
            label + "-qualify",
            self.generation,
            save(self.root / "qualification.json", qualification),
        )
        approval(MANAGER, "Registry access denied")
        approval(HUMAN)
        approved = self.snapshot()
        require(approved["exceptions"] == [draft], "human approval differs")
        path = self.package(label + "-approved", approved, engine)
        path, ack = self.install(label + "-run", engine, path, probe_mismatch=(revision == 2))
        retained = path.read_bytes()
        bad = json.loads(retained)
        bad["context"]["catalogue"] = "0" * 64
        self.store(
            "desire",
            label + "-context",
            self.desired,
            save(self.root / "invalid.json", bad),
            refusal="Registry operation conflicts",
        )
        bad = json.loads(retained)
        bad["snapshot"]["exceptions"] = []
        self.store(
            "desire",
            label + "-stripped",
            self.desired,
            save(self.root / "invalid.json", bad),
            refusal="Registry operation conflicts",
        )
        short = self.snapshot(1)
        expired = self.package(label + "-short", short, engine)
        while time.time() < short["valid_until"] + 0.05:
            time.sleep(0.05)
        self.store(
            "desire",
            label + "-expired",
            self.desired,
            expired,
            refusal="Registry operation is outside the validity interval",
        )
        status = self.store("status", *SCOPE)
        require(
            status["acknowledged"] == status["desired"] == ack,
            "failed refresh changed authority or lease",
        )
        result = self.evaluate(
            label + "-run", path, mode, engine, revision, deliver=(engine, mode) == ("sql", "enforce")
        )
        self.engine_results[engine, mode] = result
        decision = {"actor": HUMAN, "generation": self.generation, "revision": revision}
        self.report["revisions"].append(
            {
                "engine": engine,
                "mode": mode,
                "before_approval": snapshot,
                "expired_snapshot": {
                    "generation": short["generation"],
                    "issued_at": short["issued_at"],
                    "valid_until": short["valid_until"],
                    "package_sha256": sha(expired.read_bytes()),
                },
                "candidate_package_utf8": candidate.read_text(),
                "candidate_evaluation": checked,
                "qualification": qualification,
                "approval": decision,
                "approved": approved,
                "exact_package_utf8": retained.decode(),
                "ack": ack,
                "result": result,
            }
        )
        return draft, path

    def capture_tools(self):
        self.stage = "capture executables"
        directory = self.root / "tools"
        directory.mkdir(mode=0o700)
        self.tools = {}
        self.report["binary_sources"] = {}
        self.report["binaries"] = {}
        for role in TOOL_ROLES:
            source = getattr(self.args, role)
            snapshot = directory / role
            shutil.copy(source, snapshot)
            snapshot.chmod(snapshot.stat().st_mode & 0o555)
            with snapshot.open("rb") as executable:
                self.report["binaries"][role] = hashlib.file_digest(executable, "sha256").hexdigest()
            self.report["binary_sources"][role] = str(source)
            self.tools[role] = snapshot

    def run(self):
        self.capture_tools()
        self.store("migrate")
        run(
            "docker",
            "exec",
            "-i",
            os.environ["CONTINUOUS_PG_CONTAINER"],
            "psql",
            "-q",
            "-U",
            "postgres",
            "-d",
            "lookout_slice_test",
            "-v",
            "ON_ERROR_STOP=1",
            input=(HERE / "seed.sql").read_bytes(),
        )
        self.worker("init")
        parent = private_parent(Path("/tmp/normalizr"))
        with tempfile.TemporaryDirectory(prefix="registry-lifecycle-", dir=parent) as artifacts:
            self.normalize(Path(artifacts))
        binding = self.worker("bindings")
        binding["native"] = self.worker("bindings", engine="native")
        self.report["sql_source"] = binding["source"]
        binaries = self.report["binaries"]
        compiler = binaries["live"]
        schema = self.report["inputs"]["paris"]["source"]["schema_sha256"]
        save(self.root / "compiler-bytes.json", list(bytes.fromhex(compiler)))
        save(self.root / "scope.json", dict(zip(("tenant", "environment", "pipeline"), SCOPE)))
        for engine in ("native", "sql"):
            self.contexts[engine] = {
                "compiler": binaries["native"] if engine == "native" else compiler,
                "processing": binding[engine],
                "catalogue": schema,
            }
            save(self.root / (engine + "-context.json"), self.contexts[engine])
        repo = self.root / "rules"
        repo.mkdir()
        run("git", "init", "-q", "--object-format=sha1", repo)
        shutil.copyfile(HERE / "udp.yml", repo / "udp.yml")
        run("git", "-C", repo, "add", "udp.yml")
        git_env = dict(
            os.environ, GIT_AUTHOR_DATE="2026-01-01T00:00:00Z", GIT_COMMITTER_DATE="2026-01-01T00:00:00Z"
        )
        run(
            "git",
            "-C",
            repo,
            "-c",
            "user.name=Qualification",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            "Qualification rule",
            env=git_env,
        )
        self.commit = run("git", "-C", repo, "rev-parse", "HEAD").decode().strip()
        self.report["rule_commit"] = self.commit
        self.report["rule_sha256"] = sha(run("git", "-C", repo, "cat-file", "blob", f"{self.commit}:udp.yml"))
        previous = None
        for n, (engine, mode) in enumerate(
            [("native", "observe"), ("sql", "observe"), ("native", "enforce"), ("sql", "enforce")], 1
        ):
            previous, path = self.revision(n, engine, mode, previous)
        for mode in ("observe", "enforce"):
            for key in ("identities", "observations"):
                require(
                    self.engine_results["sql", mode][key] == self.engine_results["native", mode][key],
                    "engine mismatch",
                )
        self.failed_replacement(previous)
        self.change("revoke", "alice", "end", self.generation, "maintenance", 4, actor=HUMAN)
        revoked = self.snapshot()
        require(revoked["exceptions"] == [], "revocation")
        self.store("desire", "after-revoke", self.desired, path, refusal="Registry generation changed")
        restored = {}
        for engine in ("native", "sql"):
            label = "revoked-" + engine
            path = self.package(label, revoked, engine)
            path, ack = self.install(label + "-run", engine, path)
            restored[engine] = {
                "ack": ack,
                "exact_package_utf8": path.read_text(),
                "result": self.evaluate(label + "-run", path, "revoked", engine, None),
            }
        self.report["revoked"] = {"snapshot": revoked, "engines": restored}
        self.audit_governance()
        self.audit_destination()
        revoked_pin = sha(path.read_bytes())
        correction = self.worker("handover", "revoked-sql-run", package_sha256=revoked_pin)
        replay = self.report["forward_replay"]["result"]
        expected = restored["sql"]["result"]["normal"]["alerts"]
        require(correction["prior_package"] == replay["package_sha256"] and
                correction["generation"] == revoked["generation"] and
                correction["package_sha256"] == revoked_pin and
                correction["source_sha256"] == replay["source_sha256"] and
                correction["cursor"] == replay["cursor"] and
                sorted(map(encoded, correction["alerts"])) == sorted(map(encoded, expected)),
                "new-generation correction disagrees with frozen original occurrences")
        self.report["handover"] = correction
        self.audit_destination(expected)

    def failed_replacement(self, current):
        malformed = dict(
            current,
            revision=current["revision"] + 1,
            filter_yaml=current["filter_yaml"].replace("site.id|cased", "Transport|cased"),
        )
        self.change(
            "propose", "bad-guard", self.generation, save(self.root / "replacement.json", malformed)
        )
        snapshot = self.snapshot(25)
        package = self.package("last-finite-lease", snapshot, "sql")
        package, ack = self.install("original-lease", "sql", package)
        retained = package.read_bytes()
        pin = sha(retained)
        active = self.snapshot()
        require(active["exceptions"] == [current], "invalid replacement changed exclusion")
        invalid = self.package("invalid-guard", dict(active, exceptions=[malformed]), "sql")
        (self.root / "current.json").write_bytes(invalid.read_bytes())
        refused = self.worker("refuse-guard", package_sha256=sha(invalid.read_bytes()))
        self.store(
            "approve",
            "alice",
            "invalid-approval",
            self.generation,
            "maintenance",
            malformed["revision"],
            actor=HUMAN,
            refusal="Registry operation conflicts",
        )
        require(
            self.store("status", *SCOPE)["acknowledged"] == ack, "failed refresh changed acknowledged lease"
        )
        (self.root / "current.json").write_bytes(retained)
        expired = self.worker("expire", "original-lease", package_sha256=pin)
        fresh = self.snapshot()
        require(fresh["generation"] == snapshot["generation"] and fresh["exceptions"] == snapshot["exceptions"],
                "fresh authorization must retain the approved exception generation")
        fresh_path, fresh_ack = self.install("fresh-lease", "sql", self.package("fresh-lease", fresh, "sql"))
        fresh_pin = sha(fresh_path.read_bytes())
        replay = self.worker("replay-forward", "fresh-lease", package_sha256=fresh_pin)
        original_alerts = self.engine_results["sql", "enforce"]["normal"]["alerts"]
        require(replay["prior_package"] == pin and replay["package_sha256"] == fresh_pin != pin
                and replay["work"] != expired["work"] and replay["source_sha256"] == expired["source_sha256"]
                and replay["generation"] == expired["generation"] and replay["lease"] > expired["lease"]
                and sorted(map(encoded,replay["alerts"])) == sorted(map(encoded,original_alerts)),
                "authorized forward replay changed source, effective outputs or provenance")
        self.report["forward_replay"] = {"fresh_package_utf8":fresh_path.read_text(), "ack":fresh_ack, "result":replay}
        self.report["failed_replacement"] = {
            "candidate": refused,
            "active_exception": current,
            "retained_utf8": retained.decode(),
            "ack": ack,
            "expiry": expired,
        }

    def audit_governance(self):
        self.stage = "verify PostgreSQL decision history"

        def query(statement):
            return json.loads(
                run(
                    "docker",
                    "exec",
                    os.environ["CONTINUOUS_PG_CONTAINER"],
                    "psql",
                    "-At",
                    "-U",
                    "postgres",
                    "-d",
                    "lookout_slice_test",
                    "-c",
                    statement,
                )
            )

        decisions = query(
            "SELECT json_agg(json_build_object('actor',actor_id::text,'decision',decision,"
            "'revision',revision,'generation',generation) ORDER BY generation) "
            "FROM lookout.registry_exception_decision WHERE tenant='alice' AND exception_id='maintenance'"
        )
        expected = [dict(r["approval"], decision="approved") for r in self.report["revisions"]]
        expected.append({"actor": HUMAN, "decision": "revoked", "revision": 4, "generation": self.generation})
        require(decisions == expected, "persisted decision actor, revision or generation")
        reports = query(
            "SELECT json_agg(json_build_object('actor',actor_id::text,'qualification',qualification) "
            "ORDER BY revision) FROM lookout.registry_site_qualification "
            "WHERE tenant='alice' AND exception_id='maintenance'"
        )
        require(
            reports
            == [{"actor": MANAGER, "qualification": r["qualification"]} for r in self.report["revisions"]],
            "persisted candidate qualification",
        )
        self.report["decisions"] = decisions

    def audit_destination(self, corrected=()):
        self.stage = "verify destination readback"
        accepted = self.engine_results["sql", "enforce"]["normal"]["alerts"]
        immutable = {(a["tenant"], a["id"]): a for a in accepted}
        for alert in corrected:
            key = alert["tenant"], alert["id"]
            require(immutable.setdefault(key, alert) == alert, "conflicting immutable occurrence")
        if self.args.destination == "postgresql":
            rows = json.loads(
                run(
                    "docker",
                    "exec",
                    os.environ["CONTINUOUS_PG_CONTAINER"],
                    "psql",
                    "-At",
                    "-U",
                    "postgres",
                    "-c",
                    "SELECT json_agg(row_to_json(a)) FROM pipelinr_alerts a",
                )
            )
        else:
            origin = os.environ["CONTINUOUS_ES_ORIGIN"]
            with urllib.request.urlopen(
                urllib.request.Request(origin + "/pipelinr-alerts/_refresh", method="POST"), timeout=10
            ):
                pass
            with urllib.request.urlopen(
                origin + "/pipelinr-alerts/_search?size=10&track_total_hits=true", timeout=10
            ) as resp:
                hits = json.load(resp)["hits"]
            require(hits["total"] == {"value": len(immutable), "relation": "eq"}, "ES occurrence count")
            rows = [v["_source"] for v in hits["hits"]]
        require(sorted(map(encoded, rows)) == sorted(map(encoded, immutable.values())), "destination immutable contents")
        self.report["delivered_after_handover" if corrected else "delivered"] = rows


def launch(args, stack):
    if args.evidence.exists():
        raise FileExistsError(args.evidence)
    if args.scratch_root is None:
        args.scratch_root = Path(
            stack.enter_context(tempfile.TemporaryDirectory(prefix="registry-lifecycle-", dir="/tmp"))
        )
    if args.normalizr is None:
        args.normalizr = executable(
            SIBLINGS / "normalizr",
            private_parent(Path("/tmp/normalizr")),
            "normalizr",
            ["build", "-p", "normalizr", "--bin", "normalizr"],
            stack,
        )
    if args.store is None:
        args.store = executable(
            SIBLINGS / "lookout",
            private_parent(Path("/tmp/lookout")),
            "registry-admin",
            ["build", "-p", "lookout-store", "--example", "registry-admin"],
            stack,
        )
    if args.native is None:
        args.native = executable(
            HERE / "native",
            args.scratch_root,
            "registry-lifecycle-native",
            ["build", "--bin", "registry-lifecycle-native"],
            stack,
            args.runtime_target,
        )
    if args.live is None:
        args.live = executable(
            LIVE,
            args.scratch_root,
            "live",
            ["test", "--test", "live", "--no-run"],
            stack,
            args.runtime_target,
        )
    child = [sys.executable, Path(__file__).resolve(), "--inside", "--destination", args.destination]
    for key in TOOL_ROLES:
        child.extend(["--" + key, getattr(args, key).absolute()])
    for key in ("scratch_root", "evidence"):
        child.extend(["--" + key.replace("_", "-"), getattr(args, key).resolve(strict=key != "evidence")])
    return subprocess.call(
        [
            sys.executable,
            LIVE / "scripts/qualify.py",
            "--governed",
            "--destination",
            args.destination,
            "--scratch-root",
            args.scratch_root,
            "--",
            *child,
        ]
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destination", choices=["postgresql", "elasticsearch"], required=True)
    parser.add_argument(
        "--evidence", type=Path, required=True, help="new JSON report outside private scratch"
    )
    for key in TOOL_ROLES:
        parser.add_argument(
            "--" + key, type=Path, help="use an existing executable from the qualified checkout"
        )
    parser.add_argument(
        "--runtime-target", type=Path, help="owned retained Cargo target for the native and LO fixture graphs"
    )
    parser.add_argument("--scratch-root", type=Path, help="existing private nonsymlink directory")
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not args.inside:
        with ExitStack() as stack:
            return launch(args, stack)
    campaign = Campaign(args)
    with args.evidence.open("xb") as report:
        try:
            campaign.run()
        except Exception as error:
            # Keep completed evidence even when the disposable services are reaped.
            # Underlying adapter diagnostics go to stderr, outside the portable report.
            campaign.report["status"] = {
                "outcome": "failed",
                "stage": campaign.stage,
                "error_type": type(error).__name__,
            }
            raise
        else:
            campaign.report["status"] = {"outcome": "qualified"}
        finally:
            report.write(encoded(campaign.report) + b"\n")
    print(
        f"Verified {args.destination}, four qualified revisions, two original and four successor-generation immutable alerts; evidence {args.evidence}"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except subprocess.CalledProcessError as exc:
        if exc.stderr:
            sys.stderr.buffer.write(exc.stderr)
        raise
