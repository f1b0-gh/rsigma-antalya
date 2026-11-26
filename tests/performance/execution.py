"""Result admission precedes every recorded duration."""

from datetime import datetime, timezone
import json
import time
from services import ServiceError


class SemanticMismatch(ValueError):
    def __init__(self, actual, expected):
        self.actual = actual
        self.expected = expected
        super().__init__(f"Expected {expected!r}; received {actual!r}")


def admit(actual, expected):
    if actual != expected:
        raise SemanticMismatch(actual, expected)


def bucket_micros(value):
    delta = datetime.fromisoformat(value.replace("Z", "+00:00")) - datetime(
        1970, 1, 1, tzinfo=timezone.utc
    )
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def execute(services, case, route, compiled, identities=False):
    queries = compiled["queries"]
    if len(queries) != 1:
        raise ValueError("Benchmark requires one generated query per case")
    query = queries[0]
    metric = case.kind
    bucketed = case.kind != "detection" and case.window == "tumbling"
    if route.endswith("_ch"):
        if case.kind == "detection":
            columns = "id" if identities else "count() AS matches"
        else:
            columns = f"User, {metric} AS value"
            if bucketed:
                columns += ", correlation_bucket"
        suffix = (
            " ORDER BY id"
            if identities
            else (" ORDER BY User" if case.kind != "detection" else "")
        )
        settings = dict(compiled.get("settings", []))
        settings_sql = (
            " SETTINGS " + ",".join(k + "=" + v for k, v in settings.items())
            if settings
            else ""
        )
        sql = f"SELECT {columns} FROM ({query}){suffix}{settings_sql} FORMAT JSON"
        started = time.perf_counter_ns()
        body = json.loads(services.ch_query(sql))
        elapsed = time.perf_counter_ns() - started
        rows = body["data"]
        if case.kind != "detection":
            value = sorted(
                (int(r["correlation_bucket"]), r["User"], int(r["value"]))
                if bucketed
                else (r["User"], int(r["value"]))
                for r in rows
            )
        elif identities:
            value = [int(r["id"]) for r in rows]
        else:
            value = int(rows[0]["matches"])
        return value, {"wall_ns": elapsed, "engine": body.get("statistics", {})}
    if route == "pysigma_esql":
        if case.kind != "detection":
            bucket_column = ", timebucket" if bucketed else ""
            query += f" | keep User, {metric}{bucket_column} | sort User | limit 10000"
        elif identities:
            query += " | keep id | sort id | limit 100"
        else:
            query += " | stats matches=count(*) | limit 1"
        started = time.perf_counter_ns()
        body = services.es_request("POST", "/_query", {"query": query})
        elapsed = time.perf_counter_ns() - started
        if body.get("is_partial", False):
            raise ServiceError("Partial ES|QL result")
        names = [c["name"] for c in body["columns"]]
        rows = [dict(zip(names, r)) for r in body["values"]]
        if case.kind != "detection":
            value = sorted(
                (bucket_micros(r["timebucket"]), r["User"], int(r[metric]))
                if bucketed
                else (r["User"], int(r[metric]))
                for r in rows
            )
        elif identities:
            value = [int(r["id"]) for r in rows]
        else:
            value = int(rows[0]["matches"])
        return value, {"wall_ns": elapsed, "engine": {"took_ms": body.get("took")}}
    if route == "pysigma_lucene":
        body = dict(query, size=100 if identities else 0, track_total_hits=True)
        if identities:
            body.update(sort=[{"id": "asc"}], _source=["id"])
        started = time.perf_counter_ns()
        response = services.es_request(
            "POST",
            "/rsigma-bench/_search?request_cache=false&allow_partial_search_results=false",
            body,
        )
        elapsed = time.perf_counter_ns() - started
        if response.get("timed_out") or response["_shards"]["failed"]:
            raise ServiceError("Incomplete Elasticsearch search")
        if response["hits"]["total"]["relation"] != "eq":
            raise ServiceError("Approximate Elasticsearch hit count")
        if identities:
            value = [int(h["_source"]["id"]) for h in response["hits"]["hits"]]
        else:
            value = int(response["hits"]["total"]["value"])
        return value, {"wall_ns": elapsed, "engine": {"took_ms": response.get("took")}}
    raise ValueError("Unknown execution route: " + route)
