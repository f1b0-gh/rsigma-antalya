#!/usr/bin/env python3
"""Reproducible staged promotion gates on owned hot services."""

import argparse
import hashlib
import importlib.metadata
import json
from pathlib import Path
from common import CASES_BY_NAME, convert, expected
import os
from hot_profile import ProfiledServices
from storage import ingest
from paired import measure as paired_measure
from harness import Client, failure_details
from promotion_profiles import profiles
import index_profiles
from conversion import error_record
from source_evidence import snapshot
from execution import execute, admit, SemanticMismatch


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def reference_routes(services, case, binary, oracle):
    routes = {}
    refusals = {}
    for route in ["pysigma_ch", "pysigma_esql", "pysigma_lucene"]:
        if case.kind != "detection" and route == "pysigma_lucene":
            refusals[route] = {
                "status": "unsupported_profile",
                "reason": "This route does not emit bucketed correlation output",
            }
            continue
        try:
            compiled = convert(case, route, binary, 0, 1)
        except Exception as error:
            refusals[route] = {
                "status": "conversion_error",
                "causes": error_record(error),
            }
            continue
        try:
            actual, _ = execute(services, case, route, compiled)
            admit(actual, oracle)
        except SemanticMismatch as error:
            refusals[route] = {
                "status": "semantic_mismatch",
                "actual": error.actual,
                "expected": error.expected,
                "causes": error_record(error),
            }
            continue
        except Exception as error:
            refusals[route] = {"status": "engine_error", "causes": error_record(error)}
            continue
        routes[route] = (route, compiled)
    return routes, refusals


def run(args):
    if args.scalar is None:
        args.scalar = args.rust
    sizes = list(map(int, args.sizes.split(",")))
    if (
        not 1 <= args.sessions <= 4
        or not 0 <= args.warmups <= 10
        or not 1 <= args.repeats <= 100
        or not sizes
        or any(n < 0 or n > 1000000 for n in sizes)
    ):
        raise ValueError("Invalid campaign bounds")
    args.output.mkdir(parents=True, exist_ok=False)
    snapshot(args.output)
    sources = args.output / "sources" / "performance"
    sources.mkdir()
    for source in (Path(__file__).resolve().parents[2] / "tests" / "performance").glob(
        "*.py"
    ):
        (sources / source.name).write_bytes(source.read_bytes())
    report = {
        "complete": False,
        "packages": {
            name: importlib.metadata.version(name)
            for name in [
                "pysigma",
                "pysigma-backend-clickhouse",
                "pysigma-backend-elasticsearch",
            ]
        },
        "profile": "hot MergeTree, local pinned server; no Iceberg",
        "binaries": {
            k: hashlib.sha256(v.read_bytes()).hexdigest()
            for k, v in [
                ("baseline", args.baseline),
                ("scalar", args.scalar),
                ("final", args.rust),
            ]
        },
        "sessions": [],
    }
    save(args.output / "report.json", report)
    try:
        for session in range(args.sessions):
            out = args.output / f"session-{session}"
            out.mkdir()
            record = {"scales": [], "load": os.getloadavg()}
            report["sessions"].append(record)
            with ProfiledServices(out) as services:
                record["services"] = services.metadata
                client = Client(services)
                control_refusals = {}
                try:
                    for size in [8] + [n for n in sizes if n != 8]:
                        if not 0 <= size <= 1000000:
                            raise ValueError("Invalid size")
                        scale = {
                            "rows": size,
                            "storage": ingest(services, size),
                            "cases": {},
                        }
                        scale["topology_before"] = services.topology()
                        record["scales"].append(scale)
                        for name in [
                            "contains",
                            "cased",
                            "regex",
                            "empty_string",
                            "numeric_mixed_list",
                            "count",
                            "distinct",
                        ]:
                            case = CASES_BY_NAME[name]
                            numeric = {"Value": "Int64"}
                            group = {"User": "String", "Value": "Int64"}
                            full = dict(
                                group,
                                E="String",
                                E_case="String",
                                Optional="Nullable(String)",
                            )
                            routes = {
                                "baseline": (
                                    "rsigma_ch",
                                    convert(
                                        case,
                                        "rsigma_ch",
                                        args.baseline,
                                        0,
                                        1,
                                        numeric_schema=numeric,
                                    ),
                                ),
                                "scalar": (
                                    "rsigma_ch",
                                    convert(
                                        case,
                                        "rsigma_ch",
                                        args.scalar,
                                        0,
                                        1,
                                        numeric_schema=numeric,
                                        scalar_schema=full,
                                    ),
                                ),
                                "final": (
                                    "rsigma_ch",
                                    convert(
                                        case,
                                        "rsigma_ch",
                                        args.rust,
                                        0,
                                        1,
                                        numeric_schema=numeric,
                                        scalar_schema=full,
                                    ),
                                ),
                            }
                            if case.kind != "detection":
                                routes["groups_only"] = (
                                    "rsigma_ch",
                                    convert(
                                        case,
                                        "rsigma_ch",
                                        args.rust,
                                        0,
                                        1,
                                        numeric_schema=numeric,
                                        scalar_schema=group,
                                    ),
                                )
                            if case.kind != "detection":
                                aggregate = (
                                    "count()"
                                    if case.kind == "event_count"
                                    else "uniqExact(Value)"
                                )
                                sql = f"SELECT toUnixTimestamp64Micro(toDateTime64(toStartOfInterval(`@timestamp`,INTERVAL 10 SECOND),6,'UTC')) AS correlation_bucket,User,{aggregate} AS {case.kind} FROM events WHERE position(lowerUTF8(E),'attack')>0 GROUP BY correlation_bucket,User HAVING {case.kind}>=1"
                                routes["native_complete_bucket"] = (
                                    "rsigma_ch",
                                    {
                                        "queries": [sql],
                                        "settings": [],
                                        "scope": "independent fixed complete bucket control, no generalized correlation rewrite",
                                    },
                                )
                            references, refusals = reference_routes(
                                services, case, args.rust, expected(case, size)
                            )
                            if size == 8:
                                for label, (route, compiled) in list(
                                    references.items()
                                ):
                                    if case.kind != "detection":
                                        continue
                                    try:
                                        actual, _ = execute(
                                            services,
                                            case,
                                            route,
                                            compiled,
                                            identities=True,
                                        )
                                        admit(actual, list(case.ids))
                                    except Exception as error:
                                        references.pop(label)
                                        refusals[label] = {
                                            "status": "identity_admission_failure",
                                            "causes": error_record(error),
                                        }
                                control_refusals[name] = dict(refusals)
                                if case.kind == "detection":
                                    for route, compiled in routes.values():
                                        actual, _ = execute(
                                            services,
                                            case,
                                            route,
                                            compiled,
                                            identities=True,
                                        )
                                        admit(actual, list(case.ids))
                            else:
                                for route, refusal in control_refusals[name].items():
                                    references.pop(route, None)
                                    refusals[route] = dict(refusal, admission_rows=8)
                            routes.update(references)
                            scale["cases"][name] = paired_measure(
                                services,
                                case,
                                routes,
                                expected(case, size),
                                args.warmups,
                                args.repeats,
                            )
                            scale["cases"][name]["reference_refusals"] = refusals
                            save(args.output / "report.json", report)
                            print(session, size, name, "equivalent", flush=True)
                        scale["topology_after_queries"] = services.topology()
                        client.raw("DROP TABLE events")
                        if size >= 8:
                            scale["profiles"] = profiles(
                                client, args.rust, size, args.warmups, args.repeats
                            )
                            scale["indexes"] = index_profiles.profiles(
                                client,
                                args.rust,
                                size,
                                args.warmups,
                                args.repeats,
                                args.scalar,
                            )
                            scale["indexes_high_cardinality"] = index_profiles.profiles(
                                client,
                                args.rust,
                                size,
                                args.warmups,
                                args.repeats,
                                args.scalar,
                                unique_values=True,
                            )
                        save(args.output / "report.json", report)
                        print(session, size, "profiles complete", flush=True)
                finally:
                    record["counters"] = client.counters()
                    record["generated_counters"] = services.counters()
                    record["http_requests"] = services.requests
                    record["load_end"] = os.getloadavg()
                    save(args.output / "report.json", report)
        report["complete"] = True
    except Exception as error:
        report["failure"] = {
            "causes": error_record(error),
            "details": failure_details(error),
        }
        raise
    finally:
        save(args.output / "report.json", report)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--scalar",
        type=Path,
        help="Optional normalization-only intermediate emitter; defaults to --rust",
    )
    for name in ["baseline", "rust", "output"]:
        p.add_argument("--" + name, type=Path, required=True)
    p.add_argument("--sessions", type=int, default=2)
    p.add_argument("--sizes", default="0,10000,100000,1000000")
    p.add_argument("--warmups", type=int, default=2)
    p.add_argument("--repeats", type=int, default=7)
    run(p.parse_args())
