#!/usr/bin/env python3
"""Run pinned conversion and actual-engine comparisons with exact result gates."""

import argparse
import hashlib
import importlib.metadata
import json
from pathlib import Path
import platform
import statistics
import time
from cases import BASE, CASES, expected
from boundaries import qualify_windows
from conversion import ROUTES, convert, error_record
from execution import admit, execute, SemanticMismatch
from services import Services, ServiceError
from storage import ingest, MAPPING, DDL
from paired import measure as measure_paired, plans as query_plans


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def summary(samples):
    values = sorted(samples)
    return {
        "samples": len(values),
        "median_ns": statistics.median(values),
        "p95_ns": values[min(len(values) - 1, (95 * len(values) + 99) // 100 - 1)],
        "minimum_ns": values[0],
        "maximum_ns": values[-1],
    }


def source_hashes(root, directory):
    paths = list(directory.glob("*.py")) + list((directory / "src").glob("*.rs"))
    paths += [
        directory / name
        for name in [
            "Cargo.toml",
            "Cargo.lock",
            "detection-count.yml",
            "requirements.in",
            "requirements.txt",
        ]
    ]
    paths.append(root / "docs/qualification/performance.md")
    return {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(paths)
        if p.is_file()
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--sizes", default="10000,100000,1000000")
    parser.add_argument("--repeats", type=int, default=7)
    parser.add_argument("--warmups", type=int, default=2)
    parser.add_argument("--conversion-repeats", type=int, default=25)
    parser.add_argument("--direct-count", action=argparse.BooleanOptionalAction, default=True,
                        help="Generate scalar RSigma detection counts (excluding the paired numeric baseline)")
    parser.add_argument("--paired-baseline", type=Path, help="Prior conversions.json; pair numeric SQL on the same data/service")
    args = parser.parse_args()
    baseline = json.loads(args.paired_baseline.read_text())["numeric"]["rsigma_ch"] if args.paired_baseline else None
    sizes = [int(s) for s in args.sizes.split(",") if s]
    if (
        any(n < 8 or n > 1_000_000 for n in sizes)
        or not 1 <= args.repeats <= 100
        or not 0 <= args.warmups <= 10
    ):
        parser.error("Invalid measurement bounds")
    if not 1 <= args.conversion_repeats <= 1000:
        parser.error("Invalid conversion repetition count")
    args.output.mkdir(parents=True, exist_ok=False)
    root = Path(__file__).resolve().parents[2]
    metadata = {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "packages": {
            p: importlib.metadata.version(p)
            for p in [
                "pysigma",
                "pysigma-backend-elasticsearch",
                "pysigma-backend-clickhouse",
            ]
        },
        "rust_binary_sha256": hashlib.sha256(args.rust.read_bytes()).hexdigest(),
        "source_files": source_hashes(root, Path(__file__).parent),
        "schema": {"elasticsearch": MAPPING, "antalya": DDL},
        "storage_profiles": {"antalya": "hot_mergetree", "elasticsearch": "indexed_documents"},
        "deployment": "single local server per engine; no Iceberg and no Antalya swarm",
        "scope": "Synthetic complete fixed event-time bucket; ASCII caseless keyword mapping; indexed Elasticsearch versus MergeTree ordered by occurrence ID; warmed OS/page caches; result/query caches disabled; no production sizing claim",
        "arguments": dict(
            sizes=sizes,
            direct_count=args.direct_count,
            repeats=args.repeats,
            warmups=args.warmups,
            conversion_repeats=args.conversion_repeats,
        ),
    }
    if args.paired_baseline:
        metadata["paired_baseline_sha256"] = hashlib.sha256(args.paired_baseline.read_bytes()).hexdigest()
    save(args.output / "metadata.json", metadata)
    records = {}
    for case in CASES:
        records[case.name] = {}
        for route in ROUTES:
            try:
                item = convert(case, route, args.rust, 3, args.conversion_repeats)
                if item["warnings"]:
                    raise ValueError(
                        "Conversion approximation warnings: " + str(item["warnings"])
                    )
                records[case.name][route] = dict(
                    status="converted", **item, conversion=summary(item["samples_ns"])
                )
                if args.direct_count and route == "rsigma_ch" and case.kind == "detection":
                    count_query = convert(case, route, args.rust, 0, 1, direct_count=True)
                    if count_query["warnings"]:
                        raise ValueError("Detection count warnings: " + str(count_query["warnings"]))
                    records[case.name][route]["count_query"] = count_query
            except Exception as e:
                records[case.name][route] = dict(
                    status="conversion_error", causes=error_record(e)
                )
    save(args.output / "conversions.json", records)
    report = {"qualification": {}, "scales": [], "complete": False}
    try:
        with Services(args.output) as services:
            report["qualification_ingest"] = ingest(services, len(BASE))
            eligible = set()
            for case in CASES:
                report["qualification"][case.name] = {}
                for route in ROUTES:
                    item = records[case.name][route]
                    if item["status"] != "converted":
                        result = {"status": item["status"]}
                    else:
                        try:
                            actual, timing = execute(
                                services,
                                case,
                                route,
                                item,
                                identities=case.kind == "detection",
                            )
                            oracle = (
                                list(case.ids)
                                if case.kind == "detection"
                                else expected(case, len(BASE))
                            )
                            admit(actual, oracle)
                            result = {
                                "status": "equivalent",
                                "actual": actual,
                                "expected": oracle,
                                "timing": timing,
                            }
                            if "count_query" in item:
                                count, _ = execute(services, case, route, item["count_query"])
                                admit(count, len(case.ids))
                                result["direct_count"] = count
                            eligible.add((case.name, route))
                        except Exception as e:
                            result = {
                                "status": "semantic_mismatch"
                                if isinstance(e, SemanticMismatch)
                                else "engine_error",
                                "causes": error_record(e),
                            }
                            if isinstance(e, SemanticMismatch):
                                result.update(actual=e.actual, expected=e.expected)
                    report["qualification"][case.name][route] = result
                print(
                    "qualified",
                    case.name,
                    {
                        r: x["status"]
                        for r, x in report["qualification"][case.name].items()
                    },
                    flush=True,
                )
            save(args.output / "report.json", report)
            if any(
                v["rsigma_ch"]["status"] != "equivalent"
                for v in report["qualification"].values()
            ):
                raise ValueError(
                    "RSigma failed an independent correctness oracle; no throughput run is admitted"
                )
            report["windows"] = qualify_windows(services, args.rust)
            if any(
                v["rsigma_ch"]["status"] != "equivalent"
                for v in report["windows"].values()
            ):
                raise ValueError("RSigma failed the window oracle")
            for route in ROUTES:
                if report["windows"]["two_buckets"][route]["status"] != "equivalent":
                    for case in CASES:
                        if case.kind != "detection":
                            eligible.discard((case.name, route))
            report["eligible"] = [{"case": c, "route": r} for c, r in sorted(eligible)]
            save(args.output / "report.json", report)
            numeric = next(c for c in CASES if c.name == "numeric")
            paired_queries = None
            if baseline is not None:
                # Boundary probes replace the control table; restore its oracle rows.
                report["paired_control_ingest"] = ingest(services, len(BASE))
                paired_queries = {
                    "before": ("rsigma_ch", baseline),
                    "current": ("rsigma_ch", records["numeric"]["rsigma_ch"]),
                    "qualified": ("rsigma_ch", convert(numeric, "rsigma_ch", args.rust, 0, 1, numeric_schema={"Value": "Int64"})),
                    "pysigma": ("pysigma_ch", records["numeric"]["pysigma_ch"]),
                }
                for route, compiled in paired_queries.values():
                    admit(execute(services, numeric, route, compiled, identities=True)[0], list(numeric.ids))
                report["paired_plans"] = {name: query_plans(services, compiled) for name, (_, compiled) in paired_queries.items()}
            for size in sizes:
                print("ingest", size, flush=True)
                scale = {
                    "rows": size,
                    "ingestion": ingest(services, size),
                    "measurements": {},
                }
                report["scales"].append(scale)
                if paired_queries:
                    scale["paired_numeric"] = measure_paired(services, numeric, paired_queries, expected(numeric, size), args.warmups, args.repeats)
                    scale["paired_numeric"]["summaries"] = {name: summary([t["wall_ns"] for t in samples]) for name, samples in scale["paired_numeric"]["samples"].items()}
                for case in CASES:
                    scale["measurements"][case.name] = {}
                    oracle = expected(case, size)
                    for route in ROUTES:
                        if (case.name, route) not in eligible:
                            continue
                        try:
                            item = records[case.name][route]
                            item = item.get("count_query", item)
                            for _ in range(args.warmups):
                                admit(execute(services, case, route, item)[0], oracle)
                            samples = []
                            for _ in range(args.repeats):
                                actual, timing = execute(services, case, route, item)
                                admit(actual, oracle)
                                samples.append(timing)
                            scale["measurements"][case.name][route] = {
                                "status": "measured",
                                "actual": actual,
                                "summary": summary([s["wall_ns"] for s in samples]),
                                "samples": samples,
                            }
                        except Exception as e:
                            scale["measurements"][case.name][route] = {
                                "status": "semantic_mismatch" if isinstance(e, SemanticMismatch) else "engine_error",
                                "causes": error_record(e),
                            }
                            if isinstance(e, SemanticMismatch):
                                scale["measurements"][case.name][route].update(actual=e.actual, expected=e.expected)
                    print("measured", size, case.name, flush=True)
                    save(args.output / "report.json", report)
            report["complete"] = all(
                m["status"] == "measured"
                for s in report["scales"]
                for c in s["measurements"].values()
                for m in c.values()
            )
    except Exception as e:
        report["failure"] = error_record(e)
        save(args.output / "report.json", report)
        raise
    save(args.output / "report.json", report)
    if not report["complete"]:
        raise RuntimeError("One or more qualified measurements failed")


if __name__ == "__main__":
    main()
