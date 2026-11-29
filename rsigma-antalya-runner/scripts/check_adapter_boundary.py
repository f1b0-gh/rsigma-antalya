#!/usr/bin/env python3
"""Fail if the Antalya adapter resolves a PostgreSQL persistence dependency.

Inspect Cargo's resolved graph, including optional/dev dependencies: this is not
an optional-backend product. No database server or credentials are needed.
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
    print("adapter dependency boundary: no PostgreSQL (all features and test dependencies)")


if __name__ == "__main__":
    main()
