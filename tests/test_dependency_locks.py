"""Verify the checked-in dependency pins without fetching private sources."""

import re
import sys
import unittest
from pathlib import Path

from scripts.upstream import read_lock

ROOT = Path(__file__).resolve().parents[1]
ADAPTER = ROOT / "rsigma-antalya-lo"


class DependencyLocks(unittest.TestCase):
    @unittest.skipUnless(sys.version_info >= (3, 11), "Cargo lock parsing requires tomllib")
    def test_lo_patches_and_resolved_versions(self):
        import tomllib

        source, patches = read_lock(ADAPTER / "lo-commons.lock.json")
        self.assertTrue(patches)
        manifest = tomllib.loads((ADAPTER / "Cargo.toml").read_text())
        commons = manifest["patch"]["crates-io"]["object_store"]
        self.assertEqual(source["repository"], commons["git"])
        self.assertEqual(source["revision"], commons["rev"])

        packages = tomllib.loads((ADAPTER / "Cargo.lock").read_text())["package"]
        # A current direct dependency can coexist with a vulnerable transitive copy.
        minimum = {"rustls": (0, 23, 46), "rustls-webpki": (0, 103, 13), "rand": (0, 8, 6)}
        for package in packages:
            name = package["name"]
            if name in minimum:
                with self.subTest(package=name, version=package["version"]):
                    version = tuple(map(int, package["version"].split(".")))
                    self.assertGreaterEqual(version, minimum[name])

    def test_benchmark_lock_excludes_diskcache(self):
        lock = (ROOT / "tests/performance/requirements.txt").read_text()
        packages = re.findall(r"^([\w.-]+)==", lock.lower(), re.MULTILINE)
        self.assertIn("pysigma", packages)
        self.assertNotIn("diskcache", packages)
