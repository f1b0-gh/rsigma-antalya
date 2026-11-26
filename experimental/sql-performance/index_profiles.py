"""Index admission includes generated predicates and rare/common selectivity."""

import json
import time
from common import Case, convert
from harness import Query, measure, equivalent, digest
from physical import multiplier
from storage import MAPPING
from execution import execute as execute_compiled


def profiles(
    client, binary, size, warmups, repeats, scalar_binary=None, unique_values=False
):
    preparation = []
    text = "if(Value=3,'xxNeEdLeYy',E)"
    if unique_values:
        text = f"concat({text},'-',toString(id))"
    for sql in [
        "DROP TABLE IF EXISTS hp_search",
        "CREATE TABLE hp_search(id UInt64,Value Int64,E String) ENGINE=MergeTree ORDER BY id",
        f"INSERT INTO hp_search SELECT id,Value,{text} FROM hp_raw",
        "ALTER TABLE hp_search ADD INDEX hp_text lowerUTF8(E) TYPE text(tokenizer=ngrams(3)) GRANULARITY 1",
        "ALTER TABLE hp_search ADD INDEX hp_number Value TYPE bloom_filter(0.01) GRANULARITY 1",
        "ALTER TABLE hp_search MATERIALIZE INDEX hp_text SETTINGS mutations_sync=2",
        "ALTER TABLE hp_search MATERIALIZE INDEX hp_number SETTINGS mutations_sync=2",
    ]:
        start = time.perf_counter_ns()
        client.raw(sql)
        preparation.append({"sql": sql, "wall_ns": time.perf_counter_ns() - start})
    # Give Elasticsearch exactly the same logical search columns as this profile.
    start = time.perf_counter_ns()
    services = client.services
    services.es_request("DELETE", "/rsigma-bench?ignore_unavailable=true")
    services.es_request("PUT", "/rsigma-bench", MAPPING)
    m = multiplier(size)
    for offset in range(0, size, 2000):
        lines = []
        for i in range(offset, min(offset + 2000, size)):
            value = (i * m) % size
            e = (
                "xxNeEdLeYy"
                if value == 3
                else ["ATTACK", "éVa", "İ", "ß", "xattacky"][i % 5]
            )
            if unique_values:
                e += "-" + str(i)
            lines.extend(
                [
                    json.dumps({"index": {"_id": str(i)}}),
                    json.dumps({"id": i, "Value": value, "E": e}),
                ]
            )
        response = services.es_request(
            "POST", "/rsigma-bench/_bulk", raw=("\n".join(lines) + "\n").encode()
        )
        if response.get("errors"):
            raise ValueError("Index-profile Elasticsearch ingestion failed")
    services.es_request("POST", "/rsigma-bench/_refresh")
    if services.es_request("GET", "/rsigma-bench/_count")["count"] != size:
        raise ValueError("Index-profile Elasticsearch row count differs")
    preparation.append(
        {
            "engine": "elasticsearch",
            "ingest_ns": time.perf_counter_ns() - start,
            "storage": services.es_request("GET", "/rsigma-bench/_stats/store,docs")[
                "indices"
            ]["rsigma-bench"]["primaries"],
        }
    )
    client.raw("CREATE VIEW events AS SELECT * FROM hp_search")
    try:
        result = {}
        for name, selection, predicate, accept in [
            (
                "rare_substring",
                "{E|contains: needle}",
                "lowerUTF8(E) LIKE '%needle%'",
                lambda row: row[1] == 3,
            ),
            (
                "common_substring",
                "{E|contains: attack}",
                "lowerUTF8(E) LIKE '%attack%'",
                lambda row: row[1] != 3 and row[0] % 5 in (0, 4),
            ),
            ("rare_numeric", "{Value: 3}", "Value=3", lambda row: row[1] == 3),
        ]:
            compiled = convert(
                Case(name, selection, ()),
                "rsigma_ch",
                binary,
                0,
                1,
                numeric_schema={"Value": "Int64"},
                scalar_schema={"E": "String"},
            )
            (query,) = compiled["queries"]
            old = convert(
                Case(name, selection, ()),
                "rsigma_ch",
                scalar_binary or binary,
                0,
                1,
                numeric_schema={"Value": "Int64"},
                scalar_schema={"E": "String"},
            )["queries"][0]
            settings = dict(compiled["settings"])
            native = f"SELECT id FROM events WHERE {predicate} ORDER BY id"
            generated = f"SELECT id FROM ({query}) ORDER BY id"
            expected = [
                [i] for i in range(size) if accept((i, (i * multiplier(size)) % size))
            ]
            variants = {}
            admission = {}
            for label, sql in [
                ("native", native),
                ("scalar_before_index_fix", f"SELECT id FROM ({old}) ORDER BY id"),
                ("generated", generated),
            ]:
                for enabled in [0, 1]:
                    key = f"{label}_index_{enabled}"
                    bound = dict(
                        settings,
                        use_skip_indexes=str(enabled),
                        query_plan_direct_read_from_text_index=str(enabled),
                    )
                    actual = client.rows(sql, bound)[0]
                    equivalent(actual, expected)
                    admission[key] = {
                        "rows": len(actual),
                        "identities_sha256": digest(actual),
                    }
                    variants[key] = Query(
                        "SELECT count() FROM ("
                        + sql.removesuffix(" ORDER BY id")
                        + ")",
                        bound,
                    )
            case = Case(name, selection, ())
            elastic = {
                route: convert(case, route, binary, 0, 1)
                for route in ["pysigma_esql", "pysigma_lucene"]
            }
            variants.update(
                {
                    route: Query(json.dumps(compiled), format=route)
                    for route, compiled in elastic.items()
                }
            )

            def execute_variant(query):
                if query.format in elastic:
                    actual, timing = execute_compiled(
                        services, case, query.format, json.loads(query.sql)
                    )
                    return [[actual]], timing
                return client.execute(query)

            item = measure(
                execute_variant, variants, [[len(expected)]], warmups, repeats
            )
            item["identity_admission"] = admission
            item["plans"] = {
                k: client.plans(q) for k, q in variants.items() if q.format == "JSON"
            }
            result[name] = item
        return {
            "text_cardinality": "unique values"
            if unique_values
            else "six repeated values",
            "logical_columns": ["id", "Value", "E"],
            "preparation": preparation,
            "cases": result,
            "storage": client.rows(
                "SELECT sum(data_compressed_bytes),sum(secondary_indices_compressed_bytes),sum(rows) FROM system.parts WHERE active AND database=currentDatabase() AND table='hp_search'"
            )[0],
        }
    finally:
        client.raw("DROP VIEW events")
