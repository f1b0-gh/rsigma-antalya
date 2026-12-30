"""Check what the Python benchmark job reports to GitHub."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from dependency_snapshot import pins, resolve


class DependencySnapshot(unittest.TestCase):
    def setUp(self):
        self.report = {
            "version": "1",
            "install": [
                {
                    "metadata": {
                        "name": "Example",
                        "version": "2",
                        "requires_dist": ["Some_Lib>=1", "optional; extra == 'dev'"],
                    }
                },
                {"metadata": {"name": "some-lib", "version": "1.5"}},
            ],
        }
        self.pins = {"example": "2", "some-lib": "1.5"}

    def test_graph_uses_active_edges_and_direct_pins(self):
        packages = resolve(self.report, {"example": "2"}, self.pins)
        self.assertEqual(packages["example"]["relationship"], "direct")
        self.assertEqual(packages["example"]["dependencies"], ["some-lib"])
        self.assertEqual(packages["some-lib"]["relationship"], "indirect")
        self.assertEqual(packages["some-lib"]["package_url"], "pkg:pypi/some-lib@1.5")

    def test_incomplete_report_is_rejected(self):
        self.report["install"].pop()
        with self.assertRaisesRegex(ValueError, "lock"):
            resolve(self.report, {"example": "2"}, self.pins)

    def test_stale_direct_pin_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "requirements.in"):
            resolve(self.report, {"example": "3"}, self.pins)

    def test_incomplete_dependency_tree_is_rejected(self):
        self.report["install"].pop()
        with self.assertRaisesRegex(ValueError, "some-lib"):
            resolve(self.report, {"example": "2"}, {"example": "2"})

    def test_unpinned_input_is_rejected(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "requirements.in"
            path.write_text("example==2\nsome-lib>=1\n")
            with self.assertRaisesRegex(ValueError, "exact package pin"):
                pins(path)
