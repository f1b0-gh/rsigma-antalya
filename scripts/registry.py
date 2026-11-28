#!/usr/bin/env python3
"""Build an immutable registry package from a local Git commit and snapshot."""

import argparse
import json
import os
from pathlib import Path
import re
import selectors
import subprocess
import sys
from tempfile import NamedTemporaryFile
from time import monotonic


MAX_PACKAGE_BYTES = 2 * 1024 * 1024
MAX_YAML_BYTES = 262_144
MAX_ITEMS = 128
MAX_I64 = (1 << 63) - 1
COMMIT = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
DIGEST = re.compile(r"[0-9a-f]{64}")
SCOPE_FIELDS = ("tenant", "environment", "pipeline")
CONTEXT_FIELDS = ("compiler", "processing", "catalogue")
SNAPSHOT_FIELDS = ("version", "tenant", "generation", "issued_at", "valid_until", "exceptions")
EXCEPTION_FIELDS = (
    "id", "revision", "tenant", "environment", "pipeline", "rule_commit",
    "rule_ids", "filter_yaml", "valid_from", "valid_until", "reason",
)

SITE_EXCEPTION_FIELDS = tuple(key for key in EXCEPTION_FIELDS if key not in ("environment", "pipeline")) + ("owner", "ticket", "mode")


class BuildError(Exception):
    """The inputs could not produce a registry package."""


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise BuildError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def reject_constant(value):
    raise BuildError(f"invalid JSON constant {value}")


def read_json(path):
    with path.open("rb") as file:
        data = file.read(MAX_PACKAGE_BYTES + 1)
    if len(data) > MAX_PACKAGE_BYTES:
        raise BuildError("input exceeds the JSON byte budget")
    return json.loads(
        data.decode("utf-8"), object_pairs_hook=unique_object, parse_constant=reject_constant,
    )


def fields(value, expected, label):
    if not isinstance(value, dict) or value.keys() != set(expected):
        raise BuildError(f"invalid {label} fields")


def integer(value, minimum=0):
    return type(value) is int and minimum <= value <= MAX_I64


def printable(value, maximum=128):
    return (
        isinstance(value, str) and 0 < len(value) <= maximum and value.strip()
        and all(" " <= character <= "~" for character in value)
    )


def text(value):
    return isinstance(value, str) and value.strip() and "\0" not in value


def valid_commit(value):
    return isinstance(value, str) and COMMIT.fullmatch(value)


def valid_rule_id(value):
    return printable(value) and "*" not in value and "?" not in value


def validate_metadata(scope, context, snapshot):
    fields(scope, SCOPE_FIELDS, "scope")
    if not all(printable(value) for value in scope.values()):
        raise BuildError("invalid scope identifier")
    fields(context, CONTEXT_FIELDS, "context")
    if not all(isinstance(value, str) and DIGEST.fullmatch(value) for value in context.values()):
        raise BuildError("context requires lowercase SHA-256 digests")
    fields(snapshot, SNAPSHOT_FIELDS, "snapshot")
    if (
        not integer(snapshot["version"]) or snapshot["version"] not in (1, 2)
        or snapshot["tenant"] != scope["tenant"]
        or not all(integer(snapshot[key]) for key in ("generation", "issued_at", "valid_until"))
        or not 0 < snapshot["valid_until"] - snapshot["issued_at"] <= 300
    ):
        raise BuildError("invalid tenant snapshot version, generation or lease")
    exceptions = snapshot["exceptions"]
    if not isinstance(exceptions, list) or len(exceptions) > MAX_ITEMS:
        raise BuildError("snapshot exception inventory exceeds its limit or is not an array")
    ids = set()
    remaining = MAX_YAML_BYTES
    for revision in exceptions:
        fields(revision, EXCEPTION_FIELDS if snapshot["version"] == 1 else SITE_EXCEPTION_FIELDS, "exception")
        if snapshot["version"] == 2 and (
            not printable(revision["owner"]) or not printable(revision["ticket"], 1024)
            or revision["mode"] not in ("observe", "enforce")
        ):
            raise BuildError("invalid site exception governance")
        if (
            not printable(revision["id"]) or revision["id"] in ids
            or revision["tenant"] != scope["tenant"] or not integer(revision["revision"], 1)
            or (snapshot["version"] == 1 and any(
                revision[key] is not None and not printable(revision[key])
                for key in ("environment", "pipeline")))
            or not valid_commit(revision["rule_commit"])
            or not integer(revision["valid_from"]) or not integer(revision["valid_until"])
            or revision["valid_from"] >= revision["valid_until"]
            or not text(revision["reason"]) or len(revision["reason"].encode("utf-8")) > 8192
            or not text(revision["filter_yaml"])
        ):
            raise BuildError("invalid exception revision metadata or duplicate exception ID")
        targets = revision["rule_ids"]
        if (
            not isinstance(targets, list) or not 0 < len(targets) <= MAX_ITEMS
            or not all(valid_rule_id(target) for target in targets)
            or len(set(targets)) != len(targets)
        ):
            raise BuildError("invalid exception target IDs")
        ids.add(revision["id"])
        remaining -= len(revision["filter_yaml"].encode("utf-8"))
        if remaining < 0:
            raise BuildError("snapshot exceeds the YAML byte budget")
    return remaining


class Git:
    def __init__(self, repo):
        self.repo = repo
        self.deadline = monotonic() + 60
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.env.update(
            GIT_ALLOW_PROTOCOL="", GIT_NO_LAZY_FETCH="1", GIT_TERMINAL_PROMPT="0",
            GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
        )

    def read(self, limit, *args):
        command = ["git", "--no-replace-objects", "--literal-pathspecs", "-C", self.repo, *args]
        output = bytearray()
        with subprocess.Popen(
            command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            env=self.env, bufsize=0,
        ) as process:
            try:
                with selectors.DefaultSelector() as pipe:
                    pipe.register(process.stdout, selectors.EVENT_READ)
                    while True:
                        if not pipe.select(max(0, self.deadline - monotonic())):
                            raise BuildError("local Git build exceeded its deadline")
                        chunk = process.stdout.read(min(65_536, limit - len(output) + 1))
                        if not chunk:
                            break
                        output.extend(chunk)
                        if len(output) > limit:
                            raise BuildError("local Git response exceeds its byte budget")
                status = process.wait(timeout=max(0, self.deadline - monotonic()))
                if status != 0:
                    raise BuildError(f"local Git {args[0]} failed with exit status {status}")
            except subprocess.TimeoutExpired as exc:
                raise BuildError("local Git build exceeded its deadline") from exc
            finally:
                if process.poll() is None:
                    process.kill()
        return bytes(output)

    def validate_commit(self, commit):
        if not valid_commit(commit):
            raise BuildError("supply a full lowercase Git commit object ID")
        try:
            resolved = self.read(65, "rev-parse", "--verify", f"{commit}^{{commit}}")
        except BuildError as exc:
            raise BuildError("Git object must identify a commit") from exc
        if resolved != commit.encode("ascii") + b"\n":
            raise BuildError("Git object must identify a commit")

    def entries(self, commit, paths):
        # Each NUL-delimited entry has a bounded supplied path, mode and OID.
        entries = self.read(sum(len(path) + 79 for path in paths),
                            "ls-tree", "--full-tree", "-z", commit, "--", *paths)
        blobs = {}
        expected = set(paths)
        for entry in entries.split(b"\0")[:-1]:
            metadata, _, name = entry.partition(b"\t")
            path = name.decode("ascii")
            if path not in expected or path in blobs:
                raise BuildError("every rule path must identify one regular Git file")
            mode, kind, oid = metadata.decode("ascii").split(" ")
            if mode not in {"100644", "100755"} or kind != "blob" or not valid_commit(oid):
                raise BuildError("every rule path must identify one regular Git file")
            blobs[path] = oid
        if blobs.keys() != expected:
            raise BuildError("every rule path must identify one regular Git file")
        return blobs

    def read_blob(self, oid, remaining):
        size = int(self.read(32, "cat-file", "-s", oid))
        if not 0 < size <= remaining:
            raise BuildError("Git file is empty or exceeds the YAML byte budget")
        data = self.read(size, "cat-file", "blob", oid)
        if len(data) != size:
            raise BuildError("Git blob size differs from its declared object size")
        content = data.decode("utf-8")
        if not text(content):
            raise BuildError("Git rule files require nonblank UTF-8 YAML without NUL")
        return content, size


def relative_path(path):
    return printable(path, 1024) and "\\" not in path and all(
        part not in {"", ".", ".."} for part in path.split("/")
    )


def package_bytes(package):
    output = bytearray()
    encoder = json.JSONEncoder(ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    for piece in encoder.iterencode(package):
        data = piece.encode("utf-8")
        if len(output) + len(data) + 1 > MAX_PACKAGE_BYTES:
            raise BuildError("output exceeds the JSON byte budget")
        output.extend(data)
    output.append(10)
    return output


def build(args):
    paths = sorted(args.paths)
    if len(paths) > MAX_ITEMS or len(paths) != len(set(paths)):
        raise BuildError("supply at most 128 unique rule paths")
    if not all(relative_path(path) for path in paths):
        raise BuildError("supply relative Git paths without traversal")
    scope, context, snapshot = (read_json(path) for path in (args.scope, args.context, args.snapshot))
    remaining = validate_metadata(scope, context, snapshot)
    git = Git(args.repo)
    git.validate_commit(args.commit)
    blobs = git.entries(args.commit, paths)
    rules = []
    for path in paths:
        content, size = git.read_blob(blobs[path], remaining)
        remaining -= size
        rules.append({"path": path, "content": content})
    output = package_bytes({
        "version": snapshot["version"], "commit": args.commit, "scope": scope, "context": context,
        "rules": rules, "snapshot": snapshot,
    })
    # A sibling temporary file makes publication exclusive and atomic.
    with NamedTemporaryFile(dir=args.output.parent) as scratch:
        scratch.write(output)
        scratch.flush()
        os.link(scratch.name, args.output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True, help="local Git repository")
    parser.add_argument("--commit", required=True, help="full immutable Git commit object ID")
    parser.add_argument("--scope", type=Path, required=True, help="trusted deployment scope JSON")
    parser.add_argument("--context", type=Path, required=True, help="trusted compiler context JSON")
    parser.add_argument("--snapshot", type=Path, required=True, help="approved tenant snapshot JSON")
    parser.add_argument("--output", type=Path, required=True, help="new package file")
    parser.add_argument("paths", nargs="+", help="explicit rule paths relative to the Git root")
    try:
        build(parser.parse_args())
    except (BuildError, OSError, ValueError, RecursionError) as exc:
        print(f"registry: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
