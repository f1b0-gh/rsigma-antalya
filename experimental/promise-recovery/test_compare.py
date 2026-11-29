"""Focused checks for the experiment's crash and duplicate-output assertions."""

from pathlib import Path
import copy
import json
import select
import signal
import subprocess
import sys
import tempfile
import unittest

import compare


class ProcessExitTests(unittest.TestCase):
    def process(self, source, **kwargs):
        process = compare.Process([], Path.cwd(), Path("unused.log"), "", "")
        process.child = subprocess.Popen([sys.executable, "-c", source], **kwargs)
        self.addCleanup(self.reap, process.child)
        return process

    @staticmethod
    def reap(child):
        if child.poll() is None:
            child.kill()
        child.wait()

    def test_unexpected_completed_failure_is_not_a_successful_shutdown(self):
        process = self.process("raise SystemExit(7)")
        process.child.wait()
        with self.assertRaises(compare.UnexpectedProcessExit) as caught:
            process.stop()
        self.assertIsInstance(caught.exception.__cause__, subprocess.CalledProcessError)
        self.assertEqual(caught.exception.__cause__.returncode, 7)
        self.assertEqual(caught.exception.__cause__.cmd, process.child.args)

    def test_unexpected_early_success_is_not_a_running_server(self):
        process = self.process("pass")
        process.child.wait()
        with self.assertRaises(compare.ExperimentError):
            process.stop(hard=True)

    def test_prior_unrequested_kill_is_not_the_scheduled_crash_boundary(self):
        process = self.process("import time; time.sleep(60)")
        process.child.kill()
        process.child.wait()
        with self.assertRaises(compare.ExperimentError):
            process.stop(hard=True)

    def test_intentional_kill_is_reaped_and_repeated_cleanup_is_safe(self):
        process = self.process("import time; time.sleep(60)")
        process.stop(hard=True)
        self.assertEqual(process.child.returncode, -signal.SIGKILL)
        process.stop()

    def test_ignored_shutdown_signal_fails_at_the_documented_five_second_deadline(self):
        process = self.process(
            "import signal,time; signal.signal(signal.SIGINT,signal.SIG_IGN); "
            "print('ready',flush=True); time.sleep(60)",
            stdout=subprocess.PIPE, text=True,
        )
        self.addCleanup(process.child.stdout.close)
        self.assertTrue(select.select([process.child.stdout], [], [], 5)[0])
        self.assertEqual(process.child.stdout.readline(), "ready\n")
        with self.assertRaises(compare.ProcessShutdownTimeout) as caught:
            process.stop()
        self.assertIsInstance(caught.exception.__cause__, subprocess.TimeoutExpired)
        self.assertEqual(caught.exception.__cause__.timeout, 5)
        self.assertIsNotNone(process.child.poll())


class ReplayedAlertTests(unittest.TestCase):
    def setUp(self):
        self.alert = {"rule_id": "count-rule", "group_key": [["host", "fixture"]],
                      "aggregated_value": 2.0, "correlation_type": "event_count",
                      "event_refs": ["one", "two"]}

    def test_same_alert_is_accepted(self):
        compare.require_replayed_alerts([self.alert], [self.alert, copy.deepcopy(self.alert)])

    def test_same_count_with_different_alert_identity_or_evidence_is_refused(self):
        for field, value in (("rule_id", "different"), ("group_key", [["host", "other"]]),
                             ("aggregated_value", 3.0), ("event_refs", ["one", "three"])):
            with self.subTest(field=field):
                changed = dict(self.alert, **{field: value})
                with self.assertRaises(compare.ObservationMismatch):
                    compare.require_replayed_alerts([self.alert], [self.alert, changed])

    def test_missing_duplicate_is_refused(self):
        with self.assertRaises(compare.ObservationMismatch):
            compare.require_replayed_alerts([self.alert], [self.alert])


class ProfileTests(unittest.TestCase):
    def test_full_comparison_requires_promise_before_creating_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "run"
            result = subprocess.run(
                [sys.executable, compare.__file__, "--rsigma-bin", "unused",
                 "--work-dir", str(root)], capture_output=True, text=True, timeout=10,
            )
            self.assertEqual(result.returncode, 2)
            self.assertIn("--promise-bin is required", result.stderr)
            self.assertFalse(root.exists())

    def test_missing_sqlite_binary_is_failed_not_skipped_or_full_qualification(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "run"
            result = subprocess.run(
                [sys.executable, compare.__file__, "--profile", "sqlite",
                 "--rsigma-bin", str(Path(temporary) / "absent"),
                 "--work-dir", str(root)], capture_output=True, text=True, timeout=10,
            )
            self.assertNotEqual(result.returncode, 0)
            report = json.loads((root / "report.json").read_text())
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["requested_profiles"], ["sqlite"])
            self.assertEqual(report["completed_profiles"], [])
            self.assertNotIn("lo_promise", report.get("binaries", {}))
            self.assertEqual(report["observations"], {})


if __name__ == "__main__":
    unittest.main()
