#!/usr/bin/env python3
"""Trusted control-plane bridge for analyst proposals and leased registry activation.

The host supplies authenticated identities via the existing registry console's
OS-protected environment. Test success never grants approval or execution authority.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import selectors
import stat
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

import registry


class ActivationError(Exception):
    """The control plane refused or could not confirm an operation."""


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def file_digest(path):
    sha = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(65_536), b""):
            sha.update(chunk)
    return sha.hexdigest()


def decode(data):
    return json.loads(data, object_pairs_hook=registry.unique_object,
                      parse_constant=registry.reject_constant)


def command(argv):
    """Bound both streams and runtime; do not turn command output into authority."""
    streams = [bytearray(), bytearray()]
    deadline = time.monotonic() + 60
    with subprocess.Popen([str(arg) for arg in argv], stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ, 0)
                selector.register(process.stderr, selectors.EVENT_READ, 1)
                while selector.get_map():
                    ready = selector.select(max(0, deadline - time.monotonic()))
                    if not ready:
                        raise ActivationError("trusted adapter deadline exceeded")
                    for key, _ in ready:
                        part = os.read(key.fileobj.fileno(), 65_536)
                        if not part:
                            selector.unregister(key.fileobj)
                            continue
                        streams[key.data].extend(part)
                        if len(streams[key.data]) > registry.MAX_PACKAGE_BYTES:
                            raise ActivationError("trusted adapter output budget exceeded")
            status = process.wait(timeout=max(0, deadline - time.monotonic()))
            if status:
                raise ActivationError("trusted adapter refused: " + streams[1].decode(errors="replace"))
            return bytes(streams[0])
        except subprocess.TimeoutExpired as exc:
            raise ActivationError("trusted adapter deadline exceeded") from exc
        finally:
            if process.poll() is None:
                process.kill()


def atomic_json(path, value):
    """Publish one durable manifest; readers see the previous or complete new file."""
    data = canonical(value) + b"\n"
    if len(data) > registry.MAX_PACKAGE_BYTES:
        raise ActivationError("activation manifest exceeds byte budget")
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as scratch:
        name = Path(scratch.name)
        try:
            scratch.write(data)
            scratch.flush()
            os.fsync(scratch.fileno())
            os.replace(name, path)
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            name.unlink(missing_ok=True)


def invalidate(path):
    """Durably stop admission while the caller holds the refresh lock."""
    path.unlink(missing_ok=True)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def read_active(path, now=None):
    """Host batch-admission check. An acknowledgement is historical, not a lease."""
    path = Path(path)
    parent = path.parent
    directory = parent.stat()
    if (parent.resolve() != parent or directory.st_uid != os.getuid() or directory.st_mode & 0o022):
        raise ActivationError("active manifest directory is not owner-controlled")
    def controlled_file(candidate):
        metadata = candidate.lstat()
        if (not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != os.getuid()
                or metadata.st_mode & 0o022):
            raise ActivationError("active artifact must be an owner-controlled regular file")
    controlled_file(path)
    value = registry.read_json(path)
    now = int(time.time()) if now is None else now
    if (value.get("version") != 1 or type(value.get("valid_from")) is not int
            or type(value.get("valid_until")) is not int
            or not value["valid_from"] <= now < value["valid_until"]):
        raise ActivationError("active package is outside its lease")
    package = Path(value["package_path"])
    if package.parent != parent or package.name != value.get("package_id", "") + ".json":
        raise ActivationError("active package must be retained beside its manifest")
    controlled_file(package)
    with package.open("rb") as source:
        raw = source.read(registry.MAX_PACKAGE_BYTES + 1)
    if len(raw) > registry.MAX_PACKAGE_BYTES:
        raise ActivationError("active package exceeds byte budget")
    if not raw or digest(raw) != value.get("package_id"):
        raise ActivationError("active package digest mismatch")
    return value


class Bridge:
    def __init__(self, config, invoke=command, clock=time.time):
        self.config = config
        self.invoke = invoke
        self.clock = clock
        self.scope = config["scope"]
        self.directory = Path(config["state_dir"])
        if not self.directory.is_absolute():
            raise ActivationError("state_dir must be an absolute non-symlink directory")
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.validate_directory()
        self.active = self.directory / "active.json"
        self.lease = config.get("lease_seconds", 300)
        self.margin = config.get("refresh_margin_seconds", 60)
        if (type(self.lease) is not int or type(self.margin) is not int
                or not 1 <= self.margin < self.lease <= 300):
            raise ActivationError("require 1 <= refresh margin < lease <= 300 seconds")

    def validate_directory(self):
        if self.directory.is_symlink() or self.directory.resolve() != self.directory:
            raise ActivationError("state_dir must be an absolute non-symlink directory")
        metadata = self.directory.stat()
        if metadata.st_uid != os.getuid() or metadata.st_mode & 0o022:
            raise ActivationError("state_dir must be owned by the host user and writable only by its owner")

    def admin(self, *args):
        return self.invoke([self.config["lookout_admin"], *args])

    def scoped(self, operation, *args):
        return self.admin(operation, *(self.scope[key] for key in registry.SCOPE_FIELDS), *args)

    def status(self):
        return decode(self.scoped("status"))

    def prepare(self, package):
        sha = digest(package.read_bytes())
        prepared = decode(self.invoke([self.config["runner_prepare"], "prepare",
                                      self.config["runner_config"], package, sha]))
        if (prepared["package_id"] != sha or prepared["valid_until"] <= int(self.clock())):
            raise ActivationError("prepared package identity or lease mismatch")
        return prepared

    def build(self, directory, candidate=None):
        snapshot = decode(self.scoped("snapshot", self.lease))
        if candidate is not None:
            if (candidate["tenant"] != self.scope["tenant"]
                    or candidate["rule_commit"] != self.config["commit"]
                    or any(candidate[key] is not None and candidate[key] != self.scope[key]
                           for key in ("environment", "pipeline"))
                    or not candidate["valid_from"] <= snapshot["issued_at"] < candidate["valid_until"]):
                raise ActivationError("test candidate must apply to this scope and current snapshot")
            # A test-only snapshot is never sent to desire or activation. PostgreSQL
            # independently compares approved candidates when accepting a package.
            snapshot["exceptions"] = [x for x in snapshot["exceptions"] if x["id"] != candidate["id"]]
            snapshot["exceptions"].append(candidate)
        scope = directory / "scope.json"
        context = directory / "context.json"
        snapshot_path = directory / "snapshot.json"
        for path, value in ((scope, self.scope), (snapshot_path, snapshot)):
            path.write_bytes(canonical(value))
        context.write_bytes(self.invoke([self.config["runner_prepare"], "context", self.config["runner_config"]]))
        package = directory / "package.json"
        registry.build(SimpleNamespace(repo=self.config["repo"], commit=self.config["commit"],
            scope=scope, context=context, snapshot=snapshot_path, output=package, paths=self.config["paths"]))
        return package, self.prepare(package)

    def propose(self, key, generation, path):
        return decode(self.admin("analyst-propose", key, generation, path))

    def test(self, key, generation, path):
        proposal = registry.read_json(path)
        candidate = proposal["exception"]
        if candidate["tenant"] != self.scope["tenant"] or candidate["rule_commit"] != self.config["commit"]:
            raise ActivationError("candidate differs from trusted deployment scope or commit")
        with tempfile.TemporaryDirectory(prefix="test-", dir=self.directory) as directory:
            package, prepared = self.build(Path(directory), candidate)
            report = {"tenant": candidate["tenant"], "id": candidate["id"], "revision": candidate["revision"],
                "exception_sha256": digest(canonical(candidate)),
                "config_sha256": file_digest(self.config["runner_config"]),
                "candidate_package_sha256": prepared["package_id"],
                "compiler_sha256": file_digest(self.config["runner_prepare"])}
            report_path = Path(directory) / "report.json"
            report_path.write_bytes(canonical(report))
            return decode(self.admin("test-proposal", key, generation, report_path))

    def approve(self, key, generation, path):
        proposal = registry.read_json(path)["exception"]
        if proposal["tenant"] != self.scope["tenant"]:
            raise ActivationError("proposal tenant mismatch")
        # Separate human invocation; PostgreSQL checks provisioned human approver
        # membership and the exact proposal's retained test before accepting it.
        return decode(self.admin("approve", proposal["tenant"], key, generation,
                                 proposal["id"], proposal["revision"]))

    def _activate(self, package, prepared, desired):
        if desired["package"]["package_id"] != prepared["package_id"]:
            raise ActivationError("desired package differs from prepared package")
        retained = self.directory / (prepared["package_id"] + ".json")
        raw = package.read_bytes()
        # A durable immutable file precedes the manifest switch.
        if retained.is_symlink():
            raise ActivationError("retained package must not be a symlink")
        if retained.exists():
            metadata = retained.stat()
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != os.getuid() or metadata.st_mode & 0o022:
                raise ActivationError("retained package must be an owner-controlled regular file")
            with retained.open("rb") as source:
                existing = source.read(registry.MAX_PACKAGE_BYTES + 1)
            if existing != raw:
                raise ActivationError("immutable active package conflict")
        else:
            with tempfile.NamedTemporaryFile(dir=self.directory) as scratch:
                scratch.write(raw); scratch.flush(); os.fsync(scratch.fileno())
                os.link(scratch.name, retained)
        manifest = {"version": 1, "package_id": prepared["package_id"], "package_path": str(retained),
            "desired_generation": desired["generation"], "registry_generation": prepared["generation"],
            "valid_from": desired["package"]["valid_from"], "valid_until": prepared["valid_until"],
            "state_compatibility_id": prepared["state_compatibility_id"], "scope": self.scope,
            "runner_config_sha256": file_digest(self.config["runner_config"])}
        atomic_json(self.active, manifest)
        # Bound local retained artifacts even if acknowledgements keep failing.
        for old in self.directory.glob("[0-9a-f]" * 64 + ".json"):
            if old != retained:
                old.unlink()
        # This switch is activation for the file-backed local host. Other hosts
        # need their own actual switch before using the acknowledgement API.
        try:
            receipt = decode(self.scoped("ack", "activate-" + prepared["package_id"],
                                         desired["generation"], prepared["package_id"]))
        except (ActivationError, OSError, ValueError):
            # A lost reply is uncertain. Stop admission and reconcile against
            # current desired state on the next tick; never assume success.
            invalidate(self.active)
            raise
        if receipt != desired:
            invalidate(self.active)
            raise ActivationError("acknowledgement differs from desired generation")
        return {"action": "activated", **manifest}

    def tick(self):
        """One bounded control-plane cycle, safe to retry after process restart."""
        self.validate_directory()
        with (self.directory / "refresh.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ActivationError("another refresh owns the active manifest") from exc
            return self._tick()

    def _tick(self):
        status = self.status()
        desired = status["desired"]
        current = None
        if self.active.exists():
            try:
                current = read_active(self.active, int(self.clock()))
            except (ActivationError, OSError, ValueError):
                invalidate(self.active)
        if current and current["registry_generation"] != status["registry_generation"]:
            invalidate(self.active)
            current = None
        if current and desired and (current["package_id"] != desired["package"]["package_id"]
                or current["desired_generation"] != desired["generation"]):
            invalidate(self.active)
            current = None
        if desired and desired["package"]["rule_commit"] != self.config["commit"]:
            raise ActivationError("desired rule commit differs from configured rollout; update host configuration")
        if (current and current.get("scope") == self.scope
                and current.get("runner_config_sha256") == file_digest(self.config["runner_config"])
                and desired and current["package_id"] == desired["package"]["package_id"]
                and current["desired_generation"] == desired["generation"]
                and int(self.clock()) < current["valid_until"] - self.margin):
            return {"action": "current", **current}
        with tempfile.TemporaryDirectory(prefix="refresh-", dir=self.directory) as directory:
            directory = Path(directory)
            if (desired and desired["package"]["registry_generation"] == status["registry_generation"]
                    and int(self.clock()) < desired["package"]["valid_until"] - self.margin):
                package = directory / "retained.json"
                package.write_bytes(self.scoped("retained", desired["package"]["package_id"]))
                prepared = self.prepare(package)
                # The exception boundary may shorten the effective compiler lease.
                if int(self.clock()) < prepared["valid_until"] - self.margin:
                    return self._activate(package, prepared, desired)
            package, prepared = self.build(directory)
            expected = desired["generation"] if desired else 0
            desired = decode(self.admin("desire", "refresh-" + prepared["package_id"], expected, package))
            return self._activate(package, prepared, desired)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    sub = parser.add_subparsers(dest="operation", required=True)
    refresh = sub.add_parser("refresh")
    refresh.add_argument("--watch", action="store_true")
    refresh.add_argument("--poll-seconds", type=int, default=10)
    for operation in ("propose", "test", "approve"):
        cmd = sub.add_parser(operation)
        cmd.add_argument("key")
        cmd.add_argument("generation", type=int)
        cmd.add_argument("proposal", type=Path)
    args = parser.parse_args()
    try:
        bridge = Bridge(registry.read_json(args.config))
        if args.operation == "refresh":
            if not 1 <= args.poll_seconds <= bridge.margin:
                raise ActivationError("poll interval must fit within refresh margin")
            while True:
                try:
                    print(json.dumps(bridge.tick()), flush=True)
                except (ActivationError, registry.BuildError, OSError, ValueError) as exc:
                    if not args.watch:
                        raise
                    print(f"registry refresh: {exc}", file=sys.stderr, flush=True)
                if not args.watch:
                    break
                time.sleep(args.poll_seconds)
        else:
            print(json.dumps(getattr(bridge, args.operation)(args.key, args.generation, args.proposal)))
    except (ActivationError, registry.BuildError, OSError, ValueError, KeyError) as exc:
        print(f"registry activation: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
