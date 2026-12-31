"""Apply the reviewed transport dependencies to the pinned TiKV archive."""

import argparse
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

HERE = Path(__file__).resolve().parent
PIN = json.loads((HERE / "tikv-client.lock.json").read_text())
VERSION = PIN["version"]
LIMIT = 16 * 1024 * 1024


def download():
    credential = os.environ.get("CARGO_REGISTRIES_GITEA_TOKEN", "")
    if not credential.startswith("Bearer "):
        raise SystemExit("Set the Cargo Gitea read credential or supply --archive")
    connection = http.client.HTTPSConnection("git.logusoperandi.org", timeout=60)
    try:
        # Never forward the Cargo credential to a redirect target.
        path = f"/api/packages/ops/cargo/api/v1/crates/tikv-client/{VERSION}/download"
        connection.request("GET", path, headers={"Authorization": credential})
        response = connection.getresponse()
        if response.status != 200:
            raise SystemExit(f"Gitea returned HTTP {response.status}")
        return response.read(LIMIT + 1)
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="use a cached tikv-client .crate")
    args = parser.parse_args()
    if args.archive:
        with args.archive.open("rb") as source:
            data = source.read(LIMIT + 1)
    else:
        data = download()
    if len(data) > LIMIT or hashlib.sha256(data).hexdigest() != PIN["sha256"]:
        raise SystemExit("tikv-client archive differs from the reviewed package")
    patch = (HERE / "patches/tikv-client.patch").read_bytes()
    if hashlib.sha256(patch).hexdigest() != PIN["patch_sha256"]:
        raise SystemExit("TiKV manifest patch differs from the reviewed patch")
    destination = HERE / "target/tikv-client"
    if destination.exists() or destination.is_symlink():
        raise SystemExit("Prepare the adapter in a fresh build directory")
    destination.parent.mkdir(exist_ok=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("CARGO_REGISTRIES_")}
    with tempfile.TemporaryDirectory(dir=destination.parent) as scratch:
        root = Path(scratch)
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
            if not all(member.isfile() for member in archive):
                raise SystemExit("Unexpected non-file in tikv-client archive")
            archive.extractall(root, filter="data")
        client = root / f"tikv-client-{VERSION}"
        # The original package manifest uses the workspace's named registry.
        shutil.copyfile(client / "Cargo.toml.orig", client / "Cargo.toml")
        subprocess.run(
            ["patch", "--batch", "--fuzz=0", "-p1"],
            input=patch,
            cwd=client,
            env=env,
            check=True,
        )
        client.rename(destination)


if __name__ == "__main__":
    main()
