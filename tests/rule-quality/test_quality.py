"""Run the quality driver against a real, explicitly supplied RSigma binary."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).parent / "fixtures"


class RuleQuality(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        binary = os.environ.get("RSIGMA_BIN")
        if not binary:
            raise RuntimeError("RSIGMA_BIN must name the built pinned CLI")
        cls.binary = str(Path(binary).resolve(strict=True))

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.rules = self.root / "rules"
        shutil.copytree(FIXTURES / "rules", self.rules)
        self.targets = self.root / "targets.txt"
        shutil.copyfile(FIXTURES / "targets.txt", self.targets)
        self.output = self.root / "reports"

    def run_gate(self):
        return subprocess.run(
            [sys.executable, str(ROOT / "scripts/rule_quality.py"),
             "--rsigma", self.binary, "--rules", str(self.rules),
             "--targets", str(self.targets), "--output", str(self.output)],
            capture_output=True, text=True, timeout=60,
        )

    def mutate_rule(self, before, after):
        path = self.rules / "powershell.yml"
        text = path.read_text()
        self.assertIn(before, text)
        path.write_text(text.replace(before, after))

    def reports(self):
        report = json.loads((self.output / "summary.json").read_text())
        cases = ET.parse(self.output / "junit.xml").findall("testcase")
        self.assertEqual(len(cases), 4)
        self.assertEqual(set(report["gates"]), {"lint", "validate", "test", "coverage"})
        for name in report["gates"]:
            self.assertTrue((self.output / f"{name}.stdout").exists())
            self.assertTrue((self.output / f"{name}.stderr").exists())
        return report

    def test_positive_and_negative_examples_pass(self):
        result = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)
        report = self.reports()
        self.assertTrue(all(gate["passed"] for gate in report["gates"].values()))
        examples = json.loads((self.output / "test.stdout").read_text())
        self.assertEqual(examples["summary"]["passed"], 2)

    def test_invalid_rule_fails_and_keeps_all_reports(self):
        self.mutate_rule("condition: selection", "condition: nonexistent")
        self.assertEqual(self.run_gate().returncode, 1)
        self.assertFalse(self.reports()["gates"]["validate"]["passed"])

    def test_lint_warning_fails_the_gate(self):
        self.mutate_rule("level: medium\n", "")
        self.assertEqual(self.run_gate().returncode, 1)
        report = self.reports()
        self.assertFalse(report["gates"]["lint"]["passed"])
        self.assertTrue(report["gates"]["validate"]["passed"])

    def test_wrong_negative_expectation_fails(self):
        self.mutate_rule("expect: no-match", "expect: match")
        self.assertEqual(self.run_gate().returncode, 1)
        self.assertFalse(self.reports()["gates"]["test"]["passed"])

    def test_missing_examples_fail(self):
        path = self.rules / "powershell.yml"
        path.write_text(path.read_text().split("custom_attributes:")[0])
        self.assertEqual(self.run_gate().returncode, 1)
        self.assertFalse(self.reports()["gates"]["test"]["passed"])

    def test_uncovered_target_fails(self):
        self.targets.write_text("T1059.001\nT1003\n")
        self.assertEqual(self.run_gate().returncode, 1)
        self.assertFalse(self.reports()["gates"]["coverage"]["passed"])

    def test_empty_rules_and_targets_are_refused(self):
        (self.rules / "powershell.yml").unlink()
        self.assertNotEqual(self.run_gate().returncode, 0)
        self.assertFalse(self.output.exists())
        shutil.copyfile(FIXTURES / "rules/powershell.yml", self.rules / "powershell.yml")
        self.targets.write_text("# no targets\n")
        self.assertNotEqual(self.run_gate().returncode, 0)
        self.assertFalse(self.output.exists())

    def test_existing_reports_are_not_overwritten(self):
        self.output.mkdir()
        marker = self.output / "summary.json"
        marker.write_text("retained evidence")
        self.assertNotEqual(self.run_gate().returncode, 0)
        self.assertEqual(marker.read_text(), "retained evidence")


if __name__ == "__main__":
    unittest.main()
