#!/usr/bin/env python3
"""Audit generated SQL against native hot-path baselines and physical diagnostics."""

import argparse, hashlib, importlib.metadata, json, platform, statistics, sys, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests/performance"))
from cases import BASE, CASES, Case, expected
from conversion import convert, error_record
from execution import admit, execute
from hot_profile import ProfiledServices as Services, native, measure, native_transport
from storage import ingest, DDL, MAPPING
from paired import plans


def parse_args():
    parser = argparse.ArgumentParser()

    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--sessions", type=int, choices=[1, 2], default=2)
    parser.add_argument("--sizes", default="0,10000,100000,1000000")
    parser.add_argument("--warmups", type=int, default=2)
    parser.add_argument("--repeats", type=int, default=7)
    parser.add_argument("--primary-rows", type=int, default=1_000_000)
    return parser.parse_args()


def load_fixture(services, size):
    started = time.perf_counter_ns()
    result = ingest(services, size)
    result["paired_ingestion_ns"] = time.perf_counter_ns() - started
    result["ingestion_scope"] = (
        "Both engines, interleaved 2000-row batches, refresh and count/identity validation; not per-engine insert throughput"
    )
    return result


def run(args):
    sizes = [int(x) for x in args.sizes.split(",")]
    if (
        not sizes
        or any(x != 0 and not 8 <= x <= 1_000_000 for x in sizes)
        or not 0 <= args.warmups <= 10
        or not 1 <= args.repeats <= 100
        or not 16 <= args.primary_rows <= 1_000_000
    ):
        raise ValueError("Invalid audit bounds")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    before = args.baseline.resolve()
    after = args.rust.resolve()
    audit_size = sizes[-1]
    cases = [
        c
        for c in CASES
        if c.name.startswith("numeric")
        or c.name in ("contains", "equal", "array_member", "count", "distinct")
    ] + [
        Case("redundant_range", "{Value|gte: 1, Value|gt: 3, Value|lte: 8}", (3, 6)),
        Case("contradictory_range", "{Value|gte: 10, Value|lt: 4}", ()),
        Case("duplicate_all", "{Value|all: [4,4]}", (3,)),
        Case("dead_branch", "[{Value|all: [2,4]}, {Value: 8}]", (6,)),
        Case("mixed_short", "{Value: [2,2.0,4,4.0,8]}", (0, 1, 3, 6)),
    ]
    report = {
        "complete": False,
        "storage_profiles": {
            "antalya": "hot_mergetree",
            "elasticsearch": "indexed_documents",
        },
        "deployment": "single local server per engine; no Iceberg or swarm",
        "arguments": {
            "sizes": sizes,
            "warmups": args.warmups,
            "repeats": args.repeats,
            "sessions": args.sessions,
            "primary_rows": args.primary_rows,
        },
        "binaries": {
            name: hashlib.sha256(path.read_bytes()).hexdigest()
            for name, path in [("before", before), ("after", after)]
        },
        "ddl": DDL,
        "mapping": MAPPING,
        "cases": {},
        "sessions": [],
        "scope": "Generated SQL; paired route rotation; warmups/repeats recorded in arguments; original eight control identities admitted before scale counts; indexed Elasticsearch versus occurrence-ordered MergeTree; shared host warm pages, no CPU pinning; query/result caches disabled, OS/mark/JIT caches can remain warm. No production/global parity claim.",
    }
    report["environment"] = {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "packages": {
            p: importlib.metadata.version(p)
            for p in [
                "pysigma",
                "pysigma-backend-clickhouse",
                "pysigma-backend-elasticsearch",
            ]
        },
    }
    paths = (
        list((ROOT / "tests/performance").glob("*.py"))
        + [
            Path(__file__),
            Path(__file__).with_name("hot_profile.py"),
            ROOT / "upstream.lock.json",
            ROOT
            / "local/upstream/rsigma/crates/rsigma-convert/src/backends/clickhouse/mod.rs",
        ]
        + list(
            (
                ROOT
                / "local/upstream/rsigma/crates/rsigma-convert/src/backends/clickhouse"
            ).glob("numeric*.rs")
        )
    )
    report["source_hashes"] = {}
    for source in paths:
        relative = source.relative_to(ROOT)
        data = source.read_bytes()
        destination = output / "sources" / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(data)
        report["source_hashes"][str(relative)] = hashlib.sha256(data).hexdigest()

    def save():
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")

    try:
        for case in cases:
            compiled = {}
            for label, route, binary, schema in [
                ("old_qualified", "rsigma_ch", before, {"Value": "Int64"}),
                ("new_qualified", "rsigma_ch", after, {"Value": "Int64"}),
                ("new_generic", "rsigma_ch", after, None),
                ("pysigma_ch", "pysigma_ch", after, None),
                ("pysigma_esql", "pysigma_esql", after, None),
                ("pysigma_lucene", "pysigma_lucene", after, None),
            ]:
                try:
                    item = convert(case, route, binary, 3, 25, numeric_schema=schema)
                    if item["warnings"]:
                        raise ValueError(item["warnings"])
                    compiled[label] = {
                        "status": "converted",
                        "route": route,
                        "compiled": item,
                    }
                except Exception as e:
                    if label in (
                        "old_qualified",
                        "new_qualified",
                        "new_generic",
                        "native",
                    ):
                        raise
                    compiled[label] = {
                        "status": "conversion_refusal",
                        "causes": error_record(e),
                    }
            compiled["native"] = {
                "status": "converted",
                "route": "native_ch",
                "compiled": native(case),
            }
            report["cases"][case.name] = {
                "rule": case.rule(),
                "ids": case.ids,
                "routes": compiled,
            }
        save()
        for session in range(args.sessions):
            folder = output / str(session)
            folder.mkdir()
            record = {"index": session, "admission": {}, "scales": []}
            report["sessions"].append(record)
            with Services(folder) as services, services.diagnostics(record):
                record["services"] = services.metadata
                ingest(services, len(BASE))
                admitted = {}
                for case in cases:
                    admitted[case.name] = {}
                    record["admission"][case.name] = {}
                    for label, item in report["cases"][case.name]["routes"].items():
                        if item["status"] != "converted":
                            continue
                        route, compiled = item["route"], item["compiled"]
                        try:
                            actual, _ = execute(
                                services,
                                case,
                                route,
                                compiled,
                                identities=case.kind == "detection",
                            )
                            admit(
                                actual,
                                list(case.ids)
                                if case.kind == "detection"
                                else expected(case, len(BASE)),
                            )
                            admitted[case.name][label] = (route, compiled)
                            record["admission"][case.name][label] = {
                                "status": "equivalent"
                            }
                            if route.endswith("_ch"):
                                record["admission"][case.name][label]["plans"] = plans(
                                    services, compiled
                                )
                        except Exception as e:
                            if label in (
                                "old_qualified",
                                "new_qualified",
                                "new_generic",
                                "native",
                            ):
                                raise
                            record["admission"][case.name][label] = {
                                "status": "excluded",
                                "causes": error_record(e),
                            }
                save()
                for size in sizes:
                    scale = {
                        "rows": size,
                        "ingestion": load_fixture(services, size),
                        "cases": {},
                        "before": services.topology(),
                    }
                    record["scales"].append(scale)
                    for case in cases:
                        item = measure(
                            services,
                            case,
                            admitted[case.name],
                            expected(case, size),
                            args.warmups,
                            args.repeats,
                        )
                        item["medians_ms"] = {
                            k: statistics.median(v["wall_ns"] for v in vs) / 1e6
                            for k, vs in item["samples"].items()
                        }
                        scale["cases"][case.name] = item
                        save()
                        print(session, size, case.name, item["medians_ms"], flush=True)
                    scale["after"] = services.topology()
                    save()
                # Consolidation isolates part/merge overhead; it is preparation, not free query work.
                record["compaction"] = {"before": services.topology(), "cases": {}}
                started = time.perf_counter_ns()
                services.ch_query("OPTIMIZE TABLE events FINAL")
                record["compaction"]["preparation_ns"] = (
                    time.perf_counter_ns() - started
                )
                services.ch_query("SYSTEM STOP MERGES events")
                record["compaction"]["after"] = services.topology()
                for case in cases:
                    if case.name not in (
                        "numeric",
                        "numeric_mixed_list",
                        "contains",
                        "count",
                        "distinct",
                    ):
                        continue
                    queries = {
                        k: v
                        for k, v in admitted[case.name].items()
                        if v[0].endswith("_ch")
                    }
                    item = measure(
                        services,
                        case,
                        queries,
                        expected(case, audit_size),
                        args.warmups,
                        args.repeats,
                    )
                    item["medians_ms"] = {
                        k: statistics.median(v["wall_ns"] for v in vs) / 1e6
                        for k, vs in item["samples"].items()
                    }
                    record["compaction"]["cases"][case.name] = item
                    save()
                    print(
                        session,
                        "compacted_hot",
                        case.name,
                        item["medians_ms"],
                        flush=True,
                    )
                numeric = next(c for c in cases if c.name == "numeric")
                record["native_transport"] = native_transport(
                    services,
                    numeric,
                    admitted["numeric"],
                    expected(numeric, audit_size),
                    args.warmups,
                    args.repeats,
                )
                save()
                processor_ids = []
                services.extra_settings = {"log_processors_profiles": "1"}
                for label in ("new_generic", "new_qualified", "native"):
                    route, compiled = admitted["numeric"][label]
                    actual, _ = execute(services, numeric, route, compiled)
                    admit(actual, expected(numeric, audit_size))
                    processor_ids.append(services.last_request["query_id"])
                services.extra_settings = {}
                record["processors"] = services.processors(processor_ids)
                # Memory is a separate diagnostic profile, never reported as hot MergeTree.
                services.ch_query(
                    "CREATE TABLE audit_memory ENGINE=Memory AS SELECT id,Value FROM events"
                )
                services.ch_query(
                    "RENAME TABLE events TO audit_disk, audit_memory TO events"
                )
                queries = {
                    k: v for k, v in admitted["numeric"].items() if v[0].endswith("_ch")
                }
                record["memory_diagnostic"] = measure(
                    services,
                    numeric,
                    queries,
                    expected(numeric, audit_size),
                    args.warmups,
                    args.repeats,
                )
                services.ch_query(
                    "RENAME TABLE events TO audit_memory, audit_disk TO events"
                )
                services.ch_query("DROP TABLE audit_memory")
                services.ch_query("SYSTEM START MERGES events")
                save()
                services.ch_query("DROP TABLE events")
                services.ch_query(
                    "CREATE TABLE events(id UInt64,Value Int64) ENGINE=MergeTree ORDER BY Value"
                )
                services.ch_query(
                    f"INSERT INTO events SELECT number,toInt64(number) FROM numbers({args.primary_rows})"
                )
                record["primary_key"] = {}
                for name, selection, ids in [
                    (
                        "range",
                        f"{{Value|gte: {args.primary_rows - 10}}}",
                        tuple(range(args.primary_rows - 10, args.primary_rows)),
                    ),
                    (
                        "membership",
                        f"{{Value: [{args.primary_rows - 10},{args.primary_rows - 8}]}}",
                        (args.primary_rows - 10, args.primary_rows - 8),
                    ),
                ]:
                    case = Case("primary_" + name, selection, ids)
                    queries = {}
                    for label, route, binary, schema in [
                        ("old_qualified", "rsigma_ch", before, {"Value": "Int64"}),
                        ("new_qualified", "rsigma_ch", after, {"Value": "Int64"}),
                        ("pysigma_ch", "pysigma_ch", after, None),
                    ]:
                        compiled = convert(
                            case, route, binary, 0, 1, numeric_schema=schema
                        )
                        admit(
                            execute(services, case, route, compiled, identities=True)[
                                0
                            ],
                            list(ids),
                        )
                        queries[label] = (route, compiled)
                    item = measure(
                        services, case, queries, len(ids), args.warmups, args.repeats
                    )
                    item["medians_ms"] = {
                        k: statistics.median(v["wall_ns"] for v in vs) / 1e6
                        for k, vs in item["samples"].items()
                    }
                    item["index_plans"] = {
                        k: services.ch_query("EXPLAIN indexes=1 " + v[1]["queries"][0])
                        for k, v in queries.items()
                    }
                    record["primary_key"][name] = item
                    save()
                    print(session, "primary_key", name, item["medians_ms"], flush=True)
                save()
        report["complete"] = True
    except Exception as e:
        report["failure"] = {
            "causes": error_record(e),
            "measurement": getattr(e, "measurement", None),
        }
        raise
    finally:
        save()


if __name__ == "__main__":
    run(parse_args())
