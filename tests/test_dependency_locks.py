"""Verify the checked-in dependency pins without fetching private sources."""

import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ADAPTER = ROOT / "rsigma-antalya-lo"


class DependencyLocks(unittest.TestCase):
    @unittest.skipUnless(sys.version_info >= (3, 11), "Cargo lock parsing requires tomllib")
    def test_lo_patches_and_resolved_versions(self):
        import tomllib

        manifest = tomllib.loads((ADAPTER / "Cargo.toml").read_text())
        lock = tomllib.loads((ADAPTER / "Cargo.lock").read_text())
        drivers = {"lo-tikv-commit", "lo-storage-tikv", "lo-ledger-tikv", "tikv-client"}
        for patches in manifest["patch"].values():
            self.assertFalse(drivers.intersection(patches), "unexpected TiKV patch")
        for group in (lock["package"], lock.get("patch", {}).get("unused", [])):
            names = {package["name"] for package in group}
            self.assertFalse(names & drivers, sorted(names & drivers))
        self.assertIn("lo-ledger-vsr", {p["name"] for p in lock["package"]})
        config = tomllib.loads((ROOT / ".cargo/config.toml").read_text())
        index = config["registries"]["gitea"]["index"]
        self.assertEqual(index, "sparse+https://git.logusoperandi.org/api/packages/ops/cargo/")
        packages = lock["package"]
        for name, dependency in manifest["patch"]["crates-io"].items():
            with self.subTest(patch=name):
                self.assertEqual(dependency["registry"], "gitea")
                self.assertRegex(dependency["version"], r"^=\d+\.\d+\.\d+$")
                matches = [p for p in packages if p["name"] == name and p.get("source") == index]
                self.assertEqual(len(matches), 1)
                self.assertEqual(matches[0]["version"].split("+")[0], dependency["version"][1:])
                self.assertRegex(matches[0]["checksum"], r"^[0-9a-f]{64}$")
        object_store, = [p for p in packages if p["name"] == "object_store"]
        self.assertEqual(object_store["checksum"], "e79e2b2dd88e54160c23977f22421880ffe87a95a62a9f860825d2a17eccdce5")
        # A current direct dependency can coexist with a vulnerable transitive copy.
        minimum = {"rustls": (0, 23, 46), "rustls-webpki": (0, 103, 13), "rand": (0, 8, 6)}
        for package in packages:
            name = package["name"]
            if name in minimum:
                with self.subTest(package=name, version=package["version"]):
                    version = tuple(map(int, package["version"].split("+")[0].split(".")))
                    self.assertGreaterEqual(version, minimum[name])

    def test_benchmark_lock_excludes_diskcache(self):
        lock = (ROOT / "tests/performance/requirements.txt").read_text()
        packages = re.findall(r"^([\w.-]+)==", lock.lower(), re.MULTILINE)
        self.assertIn("pysigma", packages)
        self.assertNotIn("diskcache", packages)
