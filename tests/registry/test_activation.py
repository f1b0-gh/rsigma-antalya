#!/usr/bin/env python3
"""Control-plane crash, lease and immutable artifact regression tests."""
import json
import os
import stat
from unittest.mock import patch
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from registry_activation import ActivationError, Bridge, canonical, digest, read_active


class Model(Bridge):
    def __init__(self, directory):
        self.now = 100
        config = directory / "runner.json"
        config.write_text("{}")
        super().__init__({"scope": {"tenant": "a", "environment": "prod", "pipeline": "x"},
            "commit": "a" * 40, "runner_config": str(config), "state_dir": str(directory / "state"),
            "lease_seconds": 30, "refresh_margin_seconds": 10}, clock=lambda: self.now)
        self.registry_generation = 0
        self.desired = None
        self.raw = {}
        self.operations = []
        self.reject_ack = False
        self.offline = False
        self.ack = None

    def status(self):
        if self.offline:
            raise ActivationError("database unavailable")
        return {"registry_generation": self.registry_generation, "desired": self.desired,
                "acknowledged": self.ack}

    def build(self, directory, candidate=None):
        package = directory / "package.json"
        package.write_bytes(canonical({"generation": self.registry_generation, "issued_at": self.now,
                                       "valid_until": self.now + self.lease}))
        return package, self.prepare(package)

    def prepare(self, package):
        raw = package.read_bytes(); data = json.loads(raw); sha = digest(raw)
        return {"package_id": sha, "generation": data["generation"],
                "valid_until": data["valid_until"], "state_compatibility_id": "b" * 64}

    def scoped(self, operation, *args):
        self.operations.append(operation)
        if operation == "retained":
            return self.raw[args[0]]
        if operation == "ack":
            # The actual immutable package switch must precede acknowledgement.
            self.assert_active = read_active(self.active, self.now)
            self.ack = self.desired
            if self.reject_ack:
                raise ActivationError("lost acknowledgement reply")
            return canonical(self.desired)
        raise AssertionError(operation)

    def admin(self, operation, key, expected, path):
        self.operations.append(operation)
        if operation != "desire":
            raise AssertionError("refresh must never propose/test/approve")
        generation = self.desired["generation"] if self.desired else 0
        if expected != generation:
            raise ActivationError("CAS conflict")
        raw = Path(path).read_bytes(); data = json.loads(raw); sha = digest(raw)
        self.raw[sha] = raw
        self.desired = {"generation": generation + 1, "package": {"package_id": sha,
            "rule_commit": self.config["commit"], "registry_generation": data["generation"],
            "valid_from": data["issued_at"], "valid_until": data["valid_until"]}}
        return canonical(self.desired)


class ActivationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.host = Model(Path(self.temp.name))

    def test_refresh_before_expiry_and_no_approval(self):
        h = self.host
        first = h.tick(); h.now = 119
        self.assertEqual(h.tick()["action"], "current")
        h.now = 120
        second = h.tick()
        self.assertNotEqual(first["package_id"], second["package_id"])
        self.assertEqual(second["desired_generation"], 2)
        self.assertLess(h.now, first["valid_until"])
        self.assertEqual(h.operations, ["desire", "ack", "desire", "ack"])
        self.assertFalse(Path(first["package_path"]).exists())

    def test_offline_host_fails_closed_at_exact_expiry(self):
        h = self.host; h.tick(); h.offline = True; h.now = 120
        with self.assertRaises(ActivationError): h.tick()
        self.assertEqual(read_active(h.active, 129)["valid_until"], 130)
        with self.assertRaises(ActivationError): read_active(h.active, 130)

    def test_lost_ack_reconciles_retained_desired_without_duplicate_generation(self):
        h = self.host; h.reject_ack = True
        with self.assertRaises(ActivationError): h.tick()
        self.assertFalse(h.active.exists())
        self.assertEqual(h.ack["generation"], 1)
        h.reject_ack = False
        result = h.tick()
        self.assertEqual(result["desired_generation"], 1)
        self.assertEqual(h.operations, ["desire", "ack", "retained", "ack"])

    def test_observed_revocation_removes_old_activation_before_failed_build(self):
        h = self.host; h.tick(); h.registry_generation = 1
        def unavailable(*args): raise ActivationError("compiler unavailable")
        h.build = unavailable
        with self.assertRaises(ActivationError): h.tick()
        self.assertFalse(h.active.exists())

    def test_all_invalidation_paths_fsync_directory_after_removal(self):
        for case in ("lost_ack", "wrong_ack", "invalid", "registry", "desired"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                h = Model(Path(directory))
                if case == "lost_ack":
                    h.reject_ack = True
                elif case == "wrong_ack":
                    scoped = h.scoped
                    def wrong_ack(operation, *args):
                        reply = scoped(operation, *args)
                        return b"{}" if operation == "ack" else reply
                    h.scoped = wrong_ack
                else:
                    h.tick()
                    if case == "invalid":
                        h.active.write_text("invalid JSON")
                    elif case == "registry":
                        h.registry_generation += 1
                    else:
                        h.desired["generation"] += 1
                    def unavailable(*args):
                        raise ActivationError("compiler unavailable")
                    h.build = unavailable
                    h.prepare = unavailable
                removals = []
                fsync = os.fsync
                def observe(fd):
                    metadata = os.fstat(fd)
                    if stat.S_ISDIR(metadata.st_mode) and not h.active.exists():
                        self.assertEqual(metadata.st_ino, h.directory.stat().st_ino)
                        removals.append(True)
                    return fsync(fd)
                with patch("registry_activation.os.fsync", side_effect=observe):
                    with self.assertRaises(ActivationError):
                        h.tick()
                self.assertFalse(h.active.exists())
                self.assertEqual(removals, [True])

    def test_invalidation_sync_failure_preserves_io_error_and_ack_cause(self):
        h = self.host
        h.reject_ack = True
        fsync = os.fsync
        failure = OSError("directory sync failed")
        def fail_after_unlink(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode) and not h.active.exists():
                raise failure
            return fsync(fd)
        with patch("registry_activation.os.fsync", side_effect=fail_after_unlink):
            with self.assertRaises(OSError) as raised:
                h.tick()
        self.assertIs(raised.exception, failure)
        self.assertIsInstance(raised.exception.__context__, ActivationError)
        self.assertFalse(h.active.exists())

    def test_modified_package_refused(self):
        h = self.host; active = h.tick()
        Path(active["package_path"]).write_text("tampered")
        with self.assertRaises(ActivationError): read_active(h.active, h.now)

    def test_recover_missing_manifest_from_retained_package(self):
        h = self.host; first = h.tick(); h.active.unlink()
        self.assertEqual(h.tick()["package_id"], first["package_id"])
        self.assertEqual(h.desired["generation"], 1)

    def test_group_writable_state_directory_refused(self):
        h = self.host; h.tick(); h.directory.chmod(0o770)
        with self.assertRaises(ActivationError): h.tick()
        with self.assertRaises(ActivationError): read_active(h.active, h.now)

    def test_existing_retained_symlink_refused(self):
        h = self.host; first = h.tick(); artifact = Path(first["package_path"])
        original = artifact.read_bytes(); artifact.unlink()
        outside = Path(self.temp.name) / "outside.json"; outside.write_bytes(original)
        artifact.symlink_to(outside); h.active.unlink()
        with self.assertRaises(ActivationError): h.tick()
        self.assertFalse(h.active.exists())

    def test_external_commit_rollout_is_not_overwritten(self):
        h = self.host; h.tick(); h.desired["package"]["rule_commit"] = "c" * 40
        with self.assertRaises(ActivationError): h.tick()
        self.assertEqual(h.desired["generation"], 1)


if __name__ == "__main__":
    unittest.main()
