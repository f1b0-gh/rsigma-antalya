#!/usr/bin/env python3
"""Check the public runner without LO or a PostgreSQL persistence dependency.

Inspect the resolved graph including optional features and dev dependencies.
The public runner uses local paths and crates.io. The LO workspace owns its
own registry and Git dependencies.
"""
import argparse
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cargo", default="cargo")
    args = parser.parse_args()
    manifest = Path(__file__).resolve().parents[1] / "Cargo.toml"
    result = subprocess.run(
        [args.cargo, "metadata", "--locked", "--all-features", "--format-version", "1",
         "--manifest-path", str(manifest)],
        check=True, capture_output=True, text=True,
    )
    metadata = json.loads(result.stdout)
    forbidden = {"tokio-postgres", "postgres", "postgres-protocol", "postgres-types"}
    found = sorted({p["name"] for p in metadata["packages"]} & forbidden)
    if found:
        raise SystemExit("adapter still resolves PostgreSQL: " + ", ".join(found))
    public_sources = {None, "registry+https://github.com/rust-lang/crates.io-index"}
    unexpected = sorted({
        p["name"] for p in metadata["packages"]
        if p["name"].startswith("lo-") or p["source"] not in public_sources
    })
    if unexpected:
        raise SystemExit("runner resolves LO or non-crates.io sources: " + ", ".join(unexpected))
    print("runner dependency boundary verified for all features and test dependencies")


if __name__ == "__main__":
    main()
