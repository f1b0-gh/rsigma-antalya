"""Cleanup must continue after diagnostics fail."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from services import Services, ServiceError


class Cleanup(unittest.TestCase):
    def test_log_timeout_still_removes_all_owned_resources(self):
        calls = []

        def run(args, **kwargs):
            calls.append(args)
            if args[1] == "logs":
                raise subprocess.TimeoutExpired(args, 20)
            return subprocess.CompletedProcess(args, 0, "", "")

        with tempfile.TemporaryDirectory() as directory:
            service = Services(directory)
            service.names = [service.prefix + "-ch", service.prefix + "-es"]
            service.network = True
            with patch("services.subprocess.run", side_effect=run):
                with self.assertRaises(ServiceError):
                    service.__exit__(None, None, None)
            removals = [args for args in calls if "rm" in args]
            self.assertEqual(removals, [
                ["docker", "rm", "-fv", service.prefix + "-es"],
                ["docker", "rm", "-fv", service.prefix + "-ch"],
                ["docker", "network", "rm", service.prefix],
            ])
            self.assertEqual(
                len(json.loads((Path(directory) / "cleanup.json").read_text())), 5
            )


if __name__ == "__main__":
    unittest.main()
