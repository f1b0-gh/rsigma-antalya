"""Oracles reject missing effects and same-count effects with different data."""

import unittest
import hashlib
from pathlib import Path
import tempfile

from compare import ExperimentError
from s3_boundary import classify_effects, private_file, verify_payload, verify_task_input


class EffectOracleTests(unittest.TestCase):
    def test_stage_input_is_bound_before_pending_or_resolved_recovery(self):
        payload = b"required-output"
        for state in ("pending", "resolved"):
            with self.subTest(state=state):
                retained = {"state": state, "param": {"data": hashlib.sha256(payload).hexdigest()}}
                verify_task_input(retained, payload)
                with self.assertRaises(ExperimentError):
                    verify_task_input(retained, b"different-output")
                with self.assertRaises(ExperimentError):
                    verify_task_input({"state": state}, payload)

    def test_credentials_are_private_and_never_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "credentials.json"
            private_file(path, "test-only")
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                private_file(path, "replacement")

    def test_no_retained_effect_is_lost(self):
        self.assertEqual(classify_effects([], b"expected"), "lost")

    def test_one_retained_effect_is_already_completed(self):
        self.assertEqual(classify_effects([b"expected"], b"expected"), "already_completed")

    def test_two_retained_effects_are_repeated(self):
        self.assertEqual(classify_effects([b"expected", b"expected"], b"expected"), "repeated")

    def test_equal_count_with_wrong_payload_is_refused(self):
        with self.assertRaises(ExperimentError):
            classify_effects([b"other"], b"expected")

    def test_metadata_cannot_replace_payload_verification(self):
        with self.assertRaises(ExperimentError):
            verify_payload(b"changed", b"expected")


if __name__ == "__main__":
    unittest.main()
