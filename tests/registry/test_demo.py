import importlib.util
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("registry_demo", Path(__file__).with_name("demo.py"))
DEMO = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DEMO)


class DemoContracts(unittest.TestCase):
    def test_unrelated_failure_is_not_the_expected_revocation_refusal(self):
        for error in (b"connection refused", b"Registry access denied", b"Registry operation is outside the validity interval"):
            result = subprocess.CompletedProcess(["admin"], 1, b"", error)
            with patch.object(DEMO.subprocess, "run", return_value=result):
                with self.assertRaisesRegex(RuntimeError, "unexpected refusal"):
                    DEMO.run(["admin"], success=False, expected_error="Registry generation changed")
        result = subprocess.CompletedProcess(["admin"], 1, b"", b"Registry generation changed\n")
        with patch.object(DEMO.subprocess, "run", return_value=result):
            DEMO.run(["admin"], success=False, expected_error="Registry generation changed")

    def test_docker_timeout_still_removes_the_owned_container(self):
        expired = subprocess.TimeoutExpired(["docker", "run"], 90)
        cleanup = subprocess.CompletedProcess(["docker", "rm"], 0, b"", b"")
        with patch.object(DEMO.subprocess, "run", side_effect=[expired, cleanup]) as calls:
            with self.assertRaises(subprocess.TimeoutExpired):
                DEMO.run_container(["docker", "run"], "rsigma-registry-owned", b"")
            self.assertEqual(calls.call_args_list[-1].args[0], ["docker", "rm", "-f", "rsigma-registry-owned"])

    def test_failed_cleanup_is_reported(self):
        completed = subprocess.CompletedProcess(["docker", "run"], 0, b"{}", b"")
        failed = subprocess.CompletedProcess(["docker", "rm"], 1, b"", b"daemon unavailable")
        with patch.object(DEMO.subprocess, "run", side_effect=[completed, failed]):
            with self.assertRaisesRegex(RuntimeError, "fixture cleanup failed"):
                DEMO.run_container(["docker", "run"], "rsigma-registry-owned", b"")
