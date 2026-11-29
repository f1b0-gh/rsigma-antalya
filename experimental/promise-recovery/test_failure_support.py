"""Recovery failures retain actual causes and never imply completed effects."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from compare import Process, UnexpectedProcessExit
from contracts import ContractError, LostEffect
from failure_support import Operation, classify, fail_report, record, scope


class FailureSupportTests(unittest.TestCase):
    def test_actual_graceful_process_failure_preserves_status_cause_and_log_reference(self):
        with tempfile.TemporaryDirectory() as directory:
            log_path = Path(directory) / "server.log"
            process = Process([], Path(directory), log_path, "", "")
            code = ("import signal,sys,time; "
                    "signal.signal(signal.SIGINT, lambda *_: sys.exit(1)); "
                    "print('ready', flush=True); time.sleep(60)")
            with log_path.open("w") as log:
                process.child = subprocess.Popen([sys.executable, "-c", code],
                                                 stdout=subprocess.PIPE, stderr=log, text=True)
                try:
                    self.assertEqual(process.child.stdout.readline().strip(), "ready")
                    with scope(stage="publication", work_id="1" * 64, effect_id="2" * 64,
                               occurrence_id="alert:one", operation=Operation.WRITE):
                        with self.assertRaises(UnexpectedProcessExit) as caught:
                            process.stop()
                    error = caught.exception
                    self.assertIsInstance(error.__cause__, subprocess.CalledProcessError)
                    self.assertEqual(error.__cause__.returncode, 1)
                    typed = classify(error)
                    self.assertIs(typed.original, error)
                    report = {}
                    fail_report(report, error)
                    self.assertEqual(report["error"]["code"], "subprocess")
                    self.assertEqual(report["error"]["stage"], "process.shutdown")
                    self.assertEqual(report["error"]["work_id"], "1" * 64)
                    self.assertEqual(report["error"]["effect_id"], "2" * 64)
                    self.assertEqual(report["error"]["recovery_action"], "verify_existing_effect")
                    self.assertEqual(report["proof_refs"], [str(log_path)])
                    self.assertEqual(report["error"]["causes"][-1]["returncode"], 1)
                finally:
                    if process.child.poll() is None:
                        process.child.kill()
                    process.child.wait()
                    process.child.stdout.close()

    def test_actual_write_timeout_preserves_source_and_requires_verification(self):
        with scope(stage="s3.put", operation=Operation.WRITE):
            try:
                with scope(object_ref="s3://fixture/output"):
                    raise TimeoutError("diagnostic kept only in the source exception")
            except TimeoutError as error:
                typed = classify(error)
                self.assertIs(typed.original, error)
                self.assertIs(typed.__cause__, error)
                failure = typed.to_record().to_dict()
        self.assertEqual(failure["code"], "timeout")
        self.assertEqual(failure["effect_state"], "unconfirmed")
        self.assertEqual(failure["recovery_action"], "verify_existing_effect")
        self.assertNotIn("diagnostic kept", json.dumps(failure))

    def test_missing_resolved_effect_keeps_underlying_filesystem_cause(self):
        with tempfile.TemporaryDirectory() as directory:
            try:
                Path(directory, "absent").read_bytes()
            except FileNotFoundError as original:
                try:
                    raise LostEffect("resolved object is absent") from original
                except LostEffect as error:
                    typed = classify(error)
                    self.assertIs(typed.original.__cause__, original)
                    failure = typed.to_record().to_dict()
        self.assertEqual(failure["code"], "corruption")
        self.assertEqual(failure["recovery_action"], "stop")
        self.assertEqual(failure["causes"][-1]["code"], "errno:2")

    def test_unrecognized_errors_remain_incomplete_and_unconfirmed(self):
        for error in (RuntimeError("unknown condition"), ContractError("unclassified contract condition")):
            with self.subTest(source=type(error).__name__), scope(stage="worker", operation=Operation.WRITE):
                report = {}
                fail_report(report, error)
                self.assertEqual(report["status"], "incomplete")
                self.assertEqual(report["error"]["code"], "unexpected")
                self.assertEqual(report["error"]["effect_state"], "unconfirmed")
                self.assertEqual(report["error"]["recovery_action"], "stop")


if __name__ == "__main__":
    unittest.main()
