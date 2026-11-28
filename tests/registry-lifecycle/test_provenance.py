"""Input custody at the governed campaign's migration, projection and Git boundaries."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import run


class ProvenanceTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.fixture = self.root / "fixture"
        self.fixture.mkdir()
        for name in ("seed.sql", "conn.json", "udp.yml"):
            (self.fixture / name).write_bytes((run.HERE / name).read_bytes())
        self.enterContext(patch.object(run, "HERE", self.fixture))
        self.enterContext(patch.dict(os.environ, {
            "CONTINUOUS_TEST_ROOT": str(self.root), "CONTINUOUS_FIXTURE_IMAGES": "{}",
            "ANTALYA_TEST_VERSION": "fixture", "ANTALYA_TEST_CONTAINER": "fixture", "CONTINUOUS_PG_CONTAINER": "fixture",
        }))
        self.sources = {}
        for role in ("normalizr", "store", "native", "live"):
            directory = self.root / (role + "-source")
            directory.mkdir()
            source = directory / "tool"
            self.write_marker(source, role)
            self.sources[role] = source
        self.campaign = run.Campaign(argparse.Namespace(destination="postgresql", **self.sources))

    def write_marker(self, path, marker):
        path.write_text(
            "#!/bin/sh\n"
            'echo "$0" >> "$CONTINUOUS_TEST_ROOT/executed"\n'
            f"echo '{marker}' >> \"$CONTINUOUS_TEST_ROOT/markers\"\n"
            f"echo '\"{marker}\"' > \"$CONTINUOUS_TEST_ROOT/response.json\"\n"
            f"echo '\"{marker}\"'\n"
            'if [ "$1" = normalize ]; then exit 5; fi\n'
        )
        path.chmod(0o700)

    def test_replacement_before_migration_keeps_four_distinct_tool_identities(self):
        original = {role: hashlib.sha256(p.read_bytes()).hexdigest() for role, p in self.sources.items()}
        source_inodes = {path.stat().st_ino for path in self.sources.values()}
        actual_store = self.campaign.store

        def replace_before_migrate(*command):
            self.assertEqual(command, ("migrate",))
            for role, source in self.sources.items():
                replacement = source.with_name("replacement")
                self.write_marker(replacement, "replacement-" + role)
                replacement.replace(source)
            return actual_store(*command)

        actual_run = run.run

        def without_docker(*argv, **kwargs):
            if argv[0] != "docker":
                return actual_run(*argv, **kwargs)

        with patch.object(self.campaign, "store", replace_before_migrate), patch.object(run, "run", without_docker):
            with self.assertRaises(subprocess.CalledProcessError) as stopped:
                self.campaign.run()
        self.assertEqual(stopped.exception.returncode, 5)
        self.campaign.worker("bindings", engine="native")
        self.campaign.worker("bindings")
        self.campaign.store("status")
        self.assertEqual((self.root / "markers").read_text().splitlines(),
                         ["store", "live", "normalizr", "native", "live", "store"])
        executed = {Path(line) for line in (self.root / "executed").read_text().splitlines()}
        self.assertEqual({p.name for p in executed}, set(self.sources))
        self.assertTrue(all(p.is_file() and not p.is_symlink() for p in executed))
        captured_inodes = {p.stat().st_ino for p in executed}
        self.assertEqual(len(captured_inodes), 4)
        self.assertTrue(source_inodes.isdisjoint(captured_inodes))
        self.assertEqual(self.campaign.report["binaries"], original)
        self.assertEqual(self.campaign.report["binary_sources"], {k: str(v) for k, v in self.sources.items()})

    def test_input_change_between_route_projections_refuses_second_receipt(self):
        raw_input = self.fixture / "conn.json"
        sites = []

        def normalizr(tool, action, *args, **kwargs):
            if action != "normalize":
                return
            input_path = Path(args[args.index("--input") + 1])
            site = args[args.index("--route") + 1].removeprefix("collector-")
            sites.append(site)
            output = Path(args[args.index("--output") + 1])
            obj = output / ("1" * 64)
            obj.mkdir(parents=True)
            raw = output / ".raw/id"
            raw.mkdir(parents=True)
            src = {"input_sha256": hashlib.sha256(input_path.read_bytes()).hexdigest(),
                   "source": "file:" + str(input_path)}
            (raw / "receipt.json").write_text(json.dumps(src))
            receipt = dict(src, id=site, schema_id="normalizr.windows-zeek/4", execution_mode="audit",
                           engine="polars", records=3, accepted=3, evidence={"raw_receipt_id": "id"},
                           site={"site": site, "route": "collector-" + site}, schema_sha256="s",
                           output_sha256="o", outcomes_sha256="j", layout_sha256="l")
            (obj / "receipt.json").write_text(json.dumps(receipt))
            rows = [{"network": {"transport": proto}, "ecspect": {"target": {"ingestion_site": {"id": site}}}}
                    for proto in ("udp", "udp", "tcp")]
            journal = [dict(ordinal=i, payload_row=i, profile="zeek/conn") for i in range(3)]
            for name, entries in (("events", rows), ("outcomes", journal)):
                (obj / (name + ".ndjson")).write_text("\n".join(map(json.dumps, entries)))

        def project(action, engine=None):
            if sites == ["paris"]:
                raw_input.write_bytes(raw_input.read_bytes().replace(b'"orig_bytes":4', b'"orig_bytes":9'))
            return {"batch": {"events": []}, "receipt": {}}

        # Stop before inserting projections into the SQL service.
        def boundary(*args, **kwargs):
            if args[0] == "docker":
                if "psql" in args:
                    return
                self.fail("campaign accepted different raw bytes for Paris and Lyon")
            return normalizr(*args, **kwargs)

        with patch.object(run, "run", boundary), patch.object(self.campaign, "worker", project), \
                patch.object(self.campaign, "store"):
            with self.assertRaisesRegex(ValueError, "normalization input"):
                self.campaign.run()
        self.assertEqual(sites, ["paris", "lyon"])

    def test_rule_identity_survives_checkout_edit_after_commit(self):
        rule = self.fixture / "udp.yml"
        admitted = hashlib.sha256(rule.read_bytes()).hexdigest()
        actual_run = run.run

        def edit_after_commit(*args, **kwargs):
            if args[0] == "docker":
                return
            result = actual_run(*args, **kwargs)
            if args[0] == "git" and "commit" in args:
                rule.write_text("checkout changed after git commit\n")
                (self.root / "rules/udp.yml").write_text("dirty fixture working tree\n")
            return result

        def normalized(artifacts):
            self.campaign.report["inputs"]["paris"] = {"source": {"schema_sha256": "schema"}}

        class ReachedRevision(Exception):
            pass

        with patch.object(run, "run", edit_after_commit), patch.object(self.campaign, "store"), \
                patch.object(self.campaign, "worker", side_effect=lambda *a, **kw: {"source": {}, "sql": {}}), \
                patch.object(self.campaign, "normalize", normalized), \
                patch.object(self.campaign, "revision", side_effect=ReachedRevision):
            with self.assertRaises(ReachedRevision):
                self.campaign.run()
        self.assertEqual(self.campaign.report["rule_sha256"], admitted)
        self.assertNotEqual(hashlib.sha256(rule.read_bytes()).hexdigest(), admitted)


if __name__ == "__main__":
    unittest.main()
