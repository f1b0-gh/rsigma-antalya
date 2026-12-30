"""Build a GitHub dependency snapshot from a clean benchmark pip install."""

import json
import os
import re
import sys
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

LOCK = Path("tests/performance/requirements.txt")


def pins(path: Path) -> dict[str, str]:
    # Both files use exact pins. Hashes and uv annotations occupy separate lines.
    packages = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith(("#", "--hash=")):
            continue
        match = re.fullmatch(r"([\w.-]+)==([\w.+!-]+)", line.removesuffix("\\").strip())
        if not match:
            raise ValueError(f"Expected an exact package pin in {path}: {line}")
        packages[canonicalize_name(match[1])] = match[2]
    return packages


def resolve(report: dict, direct: dict[str, str], locked: dict[str, str]) -> dict:
    if report["version"] != "1":
        raise ValueError("Unsupported pip install report version")
    installed = {
        canonicalize_name(item["metadata"]["name"]): item["metadata"]
        for item in report["install"]
    }
    if not locked or {k: v["version"] for k, v in installed.items()} != locked:
        raise ValueError("Installed benchmark packages differ from the lock")
    if not direct or not direct.items() <= locked.items():
        raise ValueError("Benchmark lock disagrees with requirements.in")

    resolved = {}
    for name, metadata in installed.items():
        requirements = map(Requirement, metadata.get("requires_dist", []))
        children = {
            canonicalize_name(req.name)
            for req in requirements
            if req.marker is None or req.marker.evaluate()
        }
        if missing := children - installed.keys():
            raise ValueError(f"{name} requires missing packages {sorted(missing)}")
        resolved[name] = {
            "package_url": f"pkg:pypi/{name}@{quote(locked[name])}",
            "relationship": "direct" if name in direct else "indirect",
            "scope": "runtime",
            "dependencies": sorted(children),
        }
    return resolved


def snapshot(report: dict) -> dict:
    packages = resolve(report, pins(LOCK.with_suffix(".in")), pins(LOCK))
    repo = f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}"
    run = os.environ["GITHUB_RUN_ID"]
    sha = os.environ["GITHUB_SHA"]
    return {
        "version": 0,
        "sha": sha,
        "ref": os.environ["GITHUB_REF"],
        "scanned": datetime.now(UTC).isoformat(),
        "job": {
            "id": run,
            "correlator": "benchmark-dependencies",
            "html_url": f"{repo}/actions/runs/{run}",
        },
        "detector": {
            "name": "rsigma-benchmark-pip",
            "version": "1.0.0",
            "url": f"{repo}/blob/{sha}/tests/performance/dependency_snapshot.py",
        },
        "manifests": {
            str(LOCK): {
                "name": LOCK.name,
                "file": {"source_location": str(LOCK)},
                "resolved": packages,
            }
        },
    }


if __name__ == "__main__":
    print(json.dumps(snapshot(json.loads(Path(sys.argv[1]).read_text()))))
