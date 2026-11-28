"""Exercise the registry builder against an owned local Git repository."""

import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


BUILDER = Path(__file__).resolve().parents[2] / "scripts" / "registry.py"


class BuilderTests(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(TemporaryDirectory())
        self.root = Path(self.directory)
        self.repo = self.root / "repository"
        self.repo.mkdir()
        self.git("init", "-q")
        self.git("config", "user.name", "Registry Test")
        self.git("config", "user.email", "registry@example.invalid")
        self.content = b"# Immutable text\r\n---\r\ntitle: Original\r\n"
        (self.repo / "a.yml").write_bytes(self.content)
        (self.repo / "b.yml").write_text("title: Other\n", encoding="utf-8")
        (self.repo / "-n.yml").write_text("title: Literal path\n", encoding="utf-8")
        (self.repo / "link.yml").symlink_to("a.yml")
        self.git("add", ".")
        self.git("commit", "-qm", "Rule inputs")
        self.commit = self.git("rev-parse", "HEAD").strip().decode("ascii")
        self.scope = {"tenant": "a", "environment": "lab", "pipeline": "test"}
        self.context = {"compiler": "a" * 64, "processing": "b" * 64, "catalogue": "c" * 64}
        self.snapshot = {
            "version": 1, "tenant": "a", "generation": 0,
            "issued_at": 100, "valid_until": 200, "exceptions": [],
        }
        for key in ("scope", "context", "snapshot"):
            self.write_json(key, getattr(self, key))

    def write_json(self, key, value):
        (self.root / f"{key}.json").write_text(json.dumps(value), encoding="utf-8")

    def git(self, *args):
        return subprocess.run(
            ["git", "-C", self.repo, *args], check=True,
            capture_output=True, timeout=10,
        ).stdout

    def build(self, *paths, output="package.json", commit=None, env=None):
        file = self.root / output
        result = subprocess.run(
            [
                sys.executable, BUILDER, "--repo", self.repo,
                "--commit", self.commit if commit is None else commit,
                "--scope", self.root / "scope.json",
                "--context", self.root / "context.json",
                "--snapshot", self.root / "snapshot.json",
                "--output", file, "--", *paths,
            ],
            capture_output=True, timeout=10, env=env,
        )
        return file, result

    def assert_refused(self, diagnostic, *paths, **kwargs):
        path, result = self.build(*paths, **kwargs)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn(diagnostic, result.stderr)
        self.assertFalse(path.exists())

    def test_package_uses_sorted_immutable_exact_git_bytes(self):
        (self.repo / "a.yml").write_text("title: Dirty file\n", encoding="utf-8")
        (self.repo / "b.yml").unlink()
        first, result = self.build("b.yml", "-n.yml", "a.yml")
        self.assertEqual(result.returncode, 0, result.stderr)
        second, result = self.build("a.yml", "b.yml", "-n.yml", output="other.json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(first.read_bytes(), second.read_bytes())
        package = json.loads(first.read_bytes())
        self.assertEqual(package, {
            "version": 1, "commit": self.commit, "scope": self.scope,
            "context": self.context, "snapshot": self.snapshot,
            "rules": [
                {"path": "-n.yml", "content": "title: Literal path\n"},
                {"path": "a.yml", "content": self.content.decode("utf-8")},
                {"path": "b.yml", "content": "title: Other\n"},
            ],
        })

    def test_v1_governance_preserves_version_and_rejects_legacy_selectors(self):
        self.snapshot["version"] = 1
        self.snapshot["exceptions"] = [{
            "id": "site-exception", "revision": 1, "tenant": "a",
            "rule_commit": self.commit, "rule_ids": ["rule"], "filter_yaml": "filter",
            "valid_from": 100, "valid_until": 120, "reason": "Maintenance",
            "owner": "operations", "ticket": "OPS-42", "mode": "observe",
        }]
        self.write_json("snapshot", self.snapshot)
        path, result = self.build("a.yml")
        self.assertEqual(result.returncode, 0, result.stderr)
        package = json.loads(path.read_bytes())
        self.assertEqual(package["version"], 1)
        self.assertEqual(package["snapshot"], self.snapshot)
        self.snapshot["exceptions"][0]["environment"] = None
        self.write_json("snapshot", self.snapshot)
        self.assert_refused(b"exception fields", "a.yml", output="refused.json")

    def test_shared_v1_fixture_and_governance_refusals(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("registry_builder", BUILDER)
        builder = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(builder)
        package = json.loads((Path(__file__).parent / "fixtures" / "site-v1.json").read_bytes())
        builder.validate_metadata(package["scope"], package["context"], package["snapshot"])
        for key, value in [("owner", ""), ("ticket", ""), ("mode", "log_only"), ("mode", None)]:
            invalid = json.loads(json.dumps(package))
            invalid["snapshot"]["exceptions"][0][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(builder.BuildError):
                builder.validate_metadata(invalid["scope"], invalid["context"], invalid["snapshot"])

    def test_refuses_other_protocol_versions_even_without_exceptions(self):
        for version in (0, 2, True, "1"):
            with self.subTest(version=version):
                self.snapshot["version"] = version
                self.write_json("snapshot", self.snapshot)
                self.assert_refused(b"snapshot version", "a.yml")

    def test_replacements_and_git_environment_cannot_change_commit_provenance(self):
        (self.repo / "a.yml").write_text("title: Replacement\n", encoding="utf-8")
        self.git("add", "a.yml")
        self.git("commit", "-qm", "Replacement tree")
        self.git("replace", self.commit, "HEAD")
        env = os.environ.copy()
        env["GIT_INDEX_FILE"] = str(self.root / "fake-index")
        env["GIT_DIR"] = str(self.root / "fake-git")
        file, result = self.build("a.yml", env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(file.read_bytes())["rules"][0]["content"].encode(), self.content)

    def test_refuses_symlinks_submodules_directories_and_pathspecs(self):
        (self.repo / "dir").mkdir()
        (self.repo / "dir" / "rule.yml").write_text("title: Nested\n", encoding="utf-8")
        self.git("add", "dir")
        self.git("update-index", "--add", "--cacheinfo", f"160000,{self.commit},submodule")
        self.git("commit", "-qm", "Includes submodule and directory")
        commit = self.git("rev-parse", "HEAD").strip().decode("ascii")
        for path in ("link.yml", "submodule", "dir", "missing.yml", "*.yml", ":(glob)*.yml"):
            with self.subTest(path=path):
                self.assert_refused(b"regular Git file", path, commit=commit)
        self.assert_refused(b"relative Git paths", "../a.yml", commit=commit)
        self.assert_refused(b"unique", "a.yml", "a.yml")

    def test_refuses_references_and_annotated_tags_in_place_of_full_commit(self):
        self.assert_refused(b"full lowercase Git commit", "a.yml", commit="HEAD")
        self.git("tag", "-am", "Tag object", "v1")
        tag = self.git("rev-parse", "v1").strip().decode("ascii")
        self.assert_refused(b"must identify a commit", "a.yml", commit=tag)

    def test_refuses_oversized_blobs_and_json_without_creating_output(self):
        (self.repo / "large.yml").write_bytes(b"x" * 262145)
        self.git("add", "large.yml")
        self.git("commit", "-qm", "Over-budget YAML")
        commit = self.git("rev-parse", "HEAD").strip().decode("ascii")
        self.assert_refused(b"YAML byte budget", "large.yml", commit=commit)
        (self.root / "snapshot.json").write_bytes(b" " * (2 * 1024 * 1024 + 1))
        self.assert_refused(b"JSON byte budget", "a.yml")

    def test_refuses_duplicate_json_keys_and_missing_nullable_fields(self):
        (self.root / "scope.json").write_text(
            '{"tenant":"A","tenant":"a","environment":"lab","pipeline":"test"}',
            encoding="utf-8",
        )
        self.assert_refused(b"duplicate JSON key", "a.yml")
        self.write_json("scope", self.scope)
        self.snapshot["exceptions"] = [{
            "id": "exception", "revision": 1, "tenant": "a", "pipeline": None,
            "rule_commit": self.commit, "rule_ids": ["rule"], "filter_yaml": "filter",
            "valid_from": 100, "valid_until": 120, "reason": "missing environment",
        }]
        self.write_json("snapshot", self.snapshot)
        self.assert_refused(b"exception fields", "a.yml")


if __name__ == "__main__":
    unittest.main()
