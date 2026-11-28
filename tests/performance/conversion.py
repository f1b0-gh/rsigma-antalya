"""Convert unchanged Sigma text through independently pinned implementations."""

import json
from pathlib import Path
import subprocess
import time
from sigma.collection import SigmaCollection
from sigma.backends.clickhouse import ClickhouseBackend
from sigma.backends.elasticsearch import LuceneBackend, ESQLBackend
from sigma.processing.pipeline import ProcessingPipeline

ROUTES = ("rsigma_ch", "pysigma_ch", "pysigma_esql", "pysigma_lucene")


def error_record(error):
    causes = []
    current = error
    seen = set()
    while current is not None and id(current) not in seen and len(causes) < 8:
        seen.add(id(current))
        causes.append({"type": type(current).__name__, "message": str(current)[:5000]})
        current = (
            current.__cause__
            if current.__cause__ is not None
            else (None if current.__suppress_context__ else current.__context__)
        )
    return causes


def elastic_pipeline():
    # Explicit physical schema: original strings remain in _source/raw keyword;
    # only ordinary case-insensitive E/Tags predicates target the caseless field.
    return ProcessingPipeline.from_dict(
        {
            "name": "benchmark mapping",
            "priority": 1,
            "transformations": [
                {
                    "id": "index",
                    "type": "set_state",
                    "key": "index",
                    "val": "rsigma-bench",
                },
                {
                    "id": "caseless",
                    "type": "field_name_mapping",
                    "mapping": {"E": "E.caseless", "Tags": "Tags.caseless"},
                },
            ],
        }
    )


def python_conversion(route, rules):
    collection = SigmaCollection.from_yaml(rules)
    if route == "pysigma_ch":
        backend = ClickhouseBackend(table_name="events")
        fmt = "default"
    elif route == "pysigma_esql":
        backend = ESQLBackend(processing_pipeline=elastic_pipeline())
        fmt = "default"
    elif route == "pysigma_lucene":
        backend = LuceneBackend(processing_pipeline=elastic_pipeline())
        fmt = "dsl_lucene"
    else:
        raise ValueError("Unknown conversion route: " + route)
    result = backend.convert(collection, fmt)
    if not result:
        raise ValueError("Converter returned no query")
    return result


def detection_count_pipeline(case, route):
    if route != "rsigma_ch" or case.kind != "detection":
        raise ValueError("Direct count requires an RSigma detection")
    return Path(__file__).with_name("detection-count.yml").read_text()


def convert(
    case, route, binary, warmups=3, repeats=25, numeric_schema=None, scalar_schema=None,
    *, direct_count=False,
):
    pipeline = detection_count_pipeline(case, route) if direct_count else None
    if route == "rsigma_ch":
        request = dict(
            rules=case.rule(),
            options=dict(
                distinct_mode="exact",
                table="events",
                event_id_field="id",
                timestamp_field="@timestamp",
                array_fields="Tags",
                as_of_unix_micros=str(case.as_of_micros),
            ),
            format="default",
            warmups=warmups,
            repeats=repeats,
        )
        if pipeline is not None:
            request["pipelines"] = [pipeline]
        if numeric_schema is not None:
            request["numeric_schema"] = numeric_schema
        if scalar_schema is not None:
            request["scalar_schema"] = scalar_schema
        proc = subprocess.run(
            [str(binary)],
            input=json.dumps(request),
            capture_output=True,
            text=True,
            timeout=60,
        )
        if proc.returncode:
            raise RuntimeError("RSigma conversion failed: " + proc.stderr[:5000])
        response = json.loads(proc.stdout)
        if not response["optimized"]:
            raise ValueError("Rust benchmark must be built with --release")
        warnings = [w for q in response["queries"] for w in q["warnings"]]
        queries = [s for q in response["queries"] for s in q["sql"]]
        if direct_count and len(queries) != 1:
            raise ValueError("Direct count requires one generated query")
        return dict(
            result_shape="detection_count" if direct_count else "rows",
            queries=queries,
            samples_ns=response["samples_ns"],
            warnings=warnings,
            settings=response["settings"],
        )
    for _ in range(warmups):
        python_conversion(route, case.rule())
    samples = []
    queries = []
    rules = case.rule()
    for _ in range(repeats):
        start = time.perf_counter_ns()
        queries = python_conversion(route, rules)
        samples.append(time.perf_counter_ns() - start)
    return dict(queries=queries, samples_ns=samples, warnings=[], settings=[])
