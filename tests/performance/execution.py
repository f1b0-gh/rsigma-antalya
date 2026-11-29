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


def detection_count(rows):
    if len(rows) != 1 or not isinstance(rows[0], dict) or set(rows[0]) != {"matches"}:
        raise ValueError("Expected one detection count")
    value = rows[0]["matches"]
    # FORMAT JSON may encode UInt64 as a decimal string.
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 20:
        value = int(value)
    if type(value) is not int or not 0 <= value < 2**64:
        raise ValueError("Expected a UInt64 detection count")
    return value


def clickhouse_sql(case, compiled, identities=False):
    """Use the same SQL for execution, plans and retained-evidence verification."""
    query, = compiled['queries']
    direct_count = compiled.get('result_shape') == 'detection_count'
    if case.kind == 'detection':
        columns = 'id' if identities else 'count() AS matches'
    else:
        columns = f'User, {case.kind} AS value'
        if case.window == 'tumbling':
            columns += ', correlation_bucket'
    suffix = ' ORDER BY id' if identities else (' ORDER BY User' if case.kind != 'detection' else '')
    settings = dict(compiled.get('settings', []))
    settings_sql = ' SETTINGS ' + ','.join(k + '=' + v for k, v in settings.items()) if settings else ''
    select = query if direct_count else f'SELECT {columns} FROM ({query}){suffix}'
    return f'{select}{settings_sql}'


def execute(services, case, route, compiled, identities=False):
    queries = compiled["queries"]
    if len(queries) != 1:
        raise ValueError("Benchmark requires one generated query per case")
    direct_count = compiled.get("result_shape") == "detection_count"
    if direct_count and (route != "rsigma_ch" or case.kind != "detection" or identities):
        raise ValueError("Direct count requires an RSigma detection count")
    query = queries[0]
    metric = case.kind
    bucketed = case.kind != "detection" and case.window == "tumbling"
    if route.endswith("_ch"):
        sql = clickhouse_sql(case, compiled, identities) + ' FORMAT JSON'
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
            value = detection_count(rows)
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
