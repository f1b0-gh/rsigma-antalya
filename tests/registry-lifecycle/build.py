"""Build a single fixture executable per graph before starting leased services."""

import json
import os
import shutil
import subprocess
import tempfile
from contextlib import nullcontext
from pathlib import Path


def private_parent(path):
    path.mkdir(exist_ok=True)
    if path.is_symlink() or path.stat().st_uid != os.getuid():
        raise ValueError(f"Expected an owned directory at {path}")
    return path


def executable(source, parent, name, arguments, stack, retained_target=None):
    # Each graph is disposable independently. The binary survives until the
    # campaign exits, allowing the next graph to reuse free disk.
    output = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="registry-lifecycle-", dir=parent)))
    build_target = (
        nullcontext(private_parent(retained_target.resolve()))
        if retained_target
        else tempfile.TemporaryDirectory(dir=output)
    )
    with build_target as target:
        env = dict(
            os.environ,
            CARGO_TARGET_DIR=target,
            CARGO_BUILD_JOBS="1",
            CARGO_PROFILE_DEV_DEBUG="0",
            CARGO_PROFILE_TEST_DEBUG="0",
            CARGO_INCREMENTAL="0",
        )
        cmd = ["cargo", *arguments, "--locked", "--message-format=json-render-diagnostics"]
        with subprocess.Popen(cmd, cwd=source, env=env, stdout=subprocess.PIPE, text=True) as process:
            artifacts = [
                message["executable"]
                for message in map(json.loads, process.stdout)
                if message["reason"] == "compiler-artifact"
                and message["target"]["name"] == name
                and message.get("executable")
            ]
            if process.wait():
                raise subprocess.CalledProcessError(process.returncode, cmd)
        if len(artifacts) != 1:
            raise ValueError(f"Expected one Cargo executable for {name}, got {artifacts}")
        shutil.copy2(artifacts[0], output / name)
    return output / name
