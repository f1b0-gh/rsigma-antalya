"""Focused checks for the experiment's crash and duplicate-output assertions."""

from pathlib import Path
import copy
import signal
import subprocess
import sys
import unittest

import compare


class ProcessExitTests(unittest.TestCase):
    def process(self, source):
        process = compare.Process([], Path.cwd(), Path("unused.log"), "", "")
        process.child = subprocess.Popen([sys.executable, "-c", source])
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


if __name__ == "__main__":
    unittest.main()
