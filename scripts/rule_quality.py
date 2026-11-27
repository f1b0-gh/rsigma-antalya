#!/usr/bin/env python3
"""Run independent rule quality gates and retain their CI evidence."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import xml.etree.ElementTree as ET


def run(args):
    rules = args.rules.resolve(strict=True)
    files = [rules] if rules.is_file() else list(rules.rglob("*"))
    if not any(p.is_file() and p.suffix in {".yml", ".yaml"} for p in files):
        raise ValueError("rules must contain at least one .yml or .yaml file")
    targets = args.targets.resolve(strict=True)
    techniques = [line.strip() for line in targets.read_text().splitlines()
                  if line.strip() and not line.lstrip().startswith("#")]
    if not techniques or any(not re.fullmatch(r"T\d{4}(?:\.\d{3})?", t) for t in techniques):
        raise ValueError("targets must contain explicit ATT&CK IDs, one per line")
    if args.timeout <= 0:
        raise ValueError("timeout must be positive")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    # Prevent a developer's ambient RSIGMA_* configuration from weakening CI gates.
    env = {key: value for key, value in os.environ.items() if not key.startswith("RSIGMA_")}
    config = output / "config.yml"
    config.write_text("{}\n")
    prefix = [args.rsigma, "--output-format", "json", "--color", "never", "rule"]
    pipelines = [arg for path in args.pipeline for arg in ("--pipeline", str(path.resolve()))]
    commands = {
        "lint": ["lint", str(rules), "--fail-level", "warning", "--config", str(config)],
        "validate": ["validate", str(rules), "--fail-level", "warning", *pipelines],
        "test": ["test", "--rules", str(rules), "--fail-on-missing", *pipelines],
        "coverage": ["coverage", "--rules", str(rules), "--targets", str(targets),
                     "--fail-on-gaps", "--config", str(config),
                     "--navigator", str(output / "navigator.json")],
    }
    gates = {}
    suite = ET.Element("testsuite", name="rsigma-rule-quality", tests=str(len(commands)))
    for name, command in commands.items():
        argv = prefix + command
        started = time.monotonic()
        error = None
        with (output / f"{name}.stdout").open("wb") as stdout, \
             (output / f"{name}.stderr").open("wb") as stderr:
            try:
                result = subprocess.run(argv, stdout=stdout, stderr=stderr,
                                        env=env, timeout=args.timeout, check=False)
                code = result.returncode
            except subprocess.TimeoutExpired:
                code, error = None, f"exceeded {args.timeout}s deadline"
            except OSError as exc:
                code, error = None, str(exc)
        # Empty collections must not produce a vacuous green pipeline.
        if code == 0 and name in {"test", "coverage"}:
            try:
                summary = json.loads((output / f"{name}.stdout").read_text())["summary"]
                count = summary["rules"] if name == "test" else summary["rules_total"]
                if count <= 0 or (name == "test" and summary["exemplars"] <= 0):
                    error = "no rules or exemplars were checked"
            except (ValueError, KeyError, TypeError) as exc:
                error = f"invalid CLI summary: {exc}"
        passed = code == 0 and error is None
        elapsed = time.monotonic() - started
        gates[name] = {"argv": argv, "exit_code": code, "passed": passed,
                       "error": error, "seconds": elapsed}
        case = ET.SubElement(suite, "testcase", name=name, classname="rsigma.rule",
                             time=f"{elapsed:.3f}")
        if not passed:
            ET.SubElement(case, "failure", message=error or f"exit code {code}").text = (
                f"See {name}.stdout and {name}.stderr for the complete CLI output."
            )
        print(f"{name}: {'PASS' if passed else 'FAIL'}", flush=True)
    failures = sum(not gate["passed"] for gate in gates.values())
    suite.set("failures", str(failures))
    ET.ElementTree(suite).write(output / "junit.xml", encoding="utf-8", xml_declaration=True)
    (output / "summary.json").write_text(json.dumps({"gates": gates}, indent=2) + "\n")
    return int(failures != 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rsigma", required=True, help="path to the built pinned CLI")
    parser.add_argument("--rules", required=True, type=Path)
    parser.add_argument("--targets", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path, help="new report directory")
    parser.add_argument("--pipeline", action="append", default=[], type=Path)
    parser.add_argument("--timeout", type=int, default=300, help="seconds per gate")
    args = parser.parse_args()
    try:
        return run(args)
    except (OSError, ValueError) as exc:
        print(f"rule quality: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
