"""Hot-profile qualification beyond aggregate-only witnesses.

Physical schema and state remain owned experimental tables. Shared scans return
(rule, occurrence, original text, original body), including overlapping matches.
State counterexamples are reported as failed promotion gates, never hidden timings.
"""

import json
import time
from common import Case, convert
from harness import Query, equivalent, measure, UnsupportedProfile
from physical import multiplier


def measured(client, variants, oracle, warmups, repeats):
    result = measure(client.execute, variants, oracle, warmups, repeats)
    result["plans"] = {k: client.plans(q) for k, q in variants.items()}
    return result


def profiles(client, binary, size, warmups=2, repeats=7):
    m = multiplier(size)
    prep = []

    def execute(sql):
        start = time.perf_counter_ns()
        client.raw(sql)
        prep.append({"sql": sql, "wall_ns": time.perf_counter_ns() - start})

    for name in [
        "hp_sorted",
        "hp_raw",
        "hp_state",
        "hp_input",
        "hp_canonical",
        "hp_cached",
        "hp_append",
        "hp_plain",
        "hp_aggregate",
    ]:
        execute("DROP TABLE IF EXISTS " + name)
    execute(
        "CREATE TABLE hp_raw(id UInt64, Value Int64, E String, tenant UInt8, source UInt8, ts DateTime64(6,'UTC'), payload String, ENorm String MATERIALIZED lowerUTF8(E)) ENGINE=MergeTree ORDER BY id"
    )
    execute(
        f"INSERT INTO hp_raw(id,Value,E,tenant,source,ts,payload) SELECT number,toInt64((number*{m})%{size}),arrayElement(['ATTACK','éVa','İ','ß','xattacky'],number%5+1),number%16,intDiv(number,16)%8,fromUnixTimestamp64Micro(toInt64(1000000+number)*1000000),concat('{{\"id\":',toString(number),',\"pad\":\"',repeat('x',256),'\"}}') FROM numbers({size})"
    )
    execute(
        "CREATE TABLE hp_sorted ENGINE=MergeTree ORDER BY (tenant,source,ts,id) AS SELECT * FROM hp_raw"
    )
    start = max(0, size - 1024)
    where = f"tenant=1 AND source=0 AND ts>=fromUnixTimestamp64Micro(toInt64({1000000 + start})*1000000)"

    def body(i):
        return json.dumps({"id": i, "pad": "x" * 256}, separators=(",", ":"))

    oracle = [
        [i, body(i)] for i in range(start, size) if i % 16 == 1 and (i // 16) % 8 == 0
    ]
    variants = {
        name: Query(
            f"SELECT id,payload FROM {table} WHERE {where} ORDER BY id",
            {"optimize_move_to_prewhere": "0"},
        )
        for name, table in [
            ("occurrence_order", "hp_raw"),
            ("source_time_order", "hp_sorted"),
        ]
    }
    variants["prewhere"] = Query(
        f"SELECT id,payload FROM hp_raw PREWHERE {where} ORDER BY id",
        {"optimize_move_to_prewhere": "0"},
    )
    execute(
        "ALTER TABLE hp_raw ADD PROJECTION hp_source_time (SELECT id,tenant,source,ts,payload ORDER BY (tenant,source,ts,id))"
    )
    execute(
        "ALTER TABLE hp_raw MATERIALIZE PROJECTION hp_source_time SETTINGS mutations_sync=1"
    )
    variants["projection"] = Query(
        f"SELECT id,payload FROM hp_raw WHERE {where} ORDER BY id",
        {"optimize_use_projections": "1", "optimize_move_to_prewhere": "0"},
    )
    layout = measured(client, variants, oracle, warmups, repeats)
    layout["preparation"] = list(prep)
    layout["storage"] = client.rows(
        "SELECT table,sum(rows),sum(data_compressed_bytes),count() FROM system.parts WHERE active AND database=currentDatabase() AND table IN ('hp_raw','hp_sorted') GROUP BY table ORDER BY table"
    )[0]
    layout["projection_storage"] = client.rows(
        "SELECT name,sum(rows),sum(data_compressed_bytes) FROM system.projection_parts WHERE active AND database=currentDatabase() AND table='hp_raw' GROUP BY name"
    )[0]
    # The normalization expression is defined by the table, originals stay intact.
    normalized = {}
    for label, predicate, folded, accepted in [
        (
            "contains",
            "position(lowerUTF8(E),'attack')>0",
            "position(ENorm,'attack')>0",
            {0, 4},
        ),
        ("unicode", "lowerUTF8(E)=lowerUTF8('éVa')", "ENorm=lowerUTF8('éVa')", {1}),
        ("cased", "E='ATTACK'", "E='ATTACK'", {0}),
    ]:
        normalized[label] = measured(
            client,
            {
                "query_normalization": Query(
                    f"SELECT count() FROM hp_raw WHERE {predicate}"
                ),
                "stored_normalization": Query(
                    f"SELECT count() FROM hp_raw WHERE {folded}"
                ),
            },
            [[sum(i % 5 in accepted for i in range(size))]],
            warmups,
            repeats,
        )
    # Read actual original payloads. A count-only equivalence would miss lost rule IDs.
    cases = [
        Case("r0", f"{{Value|gte: {max(0, size - 8)}}}", ()),
        Case("r1", f"{{Value: [{max(0, size - 5)},{max(0, size - 3)}]}}", ()),
        Case("r2", "{Value|lt: 3}", ()),
        Case("r3", f"{{Value|gte: {max(0, size - 5)}, tenant: 1}}", ()),
    ]
    client.raw("DROP VIEW IF EXISTS events")
    client.raw("CREATE VIEW events AS SELECT * FROM hp_raw")
    compiled = [
        convert(
            c,
            "rsigma_ch",
            binary,
            0,
            1,
            numeric_schema={"Value": "Int64", "tenant": "UInt8"},
        )
        for c in cases
    ]
    prefix = "SELECT * FROM events WHERE "
    if any(
        len(q["queries"]) != 1
        or not q["queries"][0].startswith(prefix)
        or q["warnings"]
        for q in compiled
    ):
        raise UnsupportedProfile("Shared detection shape changed")
    settings = [dict(q["settings"]) for q in compiled]
    if any(q != settings[0] for q in settings):
        raise UnsupportedProfile("Shared scan settings differ")
    predicates = [q["queries"][0][len(prefix) :] for q in compiled]
    separate = tuple(
        f"SELECT '{c.name}',id,E,payload FROM ({q['queries'][0]}) ORDER BY id"
        for c, q in zip(cases, compiled)
    )
    matches = ",".join(
        f"('{c.name}',ifNull(({p}),false))" for c, p in zip(cases, predicates)
    )
    shared = f"SELECT hit.1,id,E,payload FROM (SELECT * FROM events WHERE {' OR '.join('(' + p + ')' for p in predicates)}) ARRAY JOIN arrayFilter(x->x.2,[{matches}]) AS hit ORDER BY hit.1,id"
    inv = pow(m, -1, size)
    expected = []
    values = [
        range(max(0, size - 8), size),
        {max(0, size - 5), max(0, size - 3)},
        range(min(3, size)),
        range(max(0, size - 5), size),
    ]
    for index, (case, vs) in enumerate(zip(cases, values)):
        for v in vs:
            i = (v * inv) % size
            if index == 3 and i % 16 != 1:
                continue
            expected.append(
                [case.name, i, ["ATTACK", "éVa", "İ", "ß", "xattacky"][i % 5], body(i)]
            )
    expected.sort()

    def full_execute(q):
        start = time.perf_counter_ns()
        rows = []
        stats = []
        for sql in q.batch or (q.sql,):
            values, counters = client.rows(sql, q.settings)
            rows.extend(values)
            stats.append(counters)
        rows.sort()
        return rows, {"wall_ns": time.perf_counter_ns() - start, "engine": stats}

    variants = {
        "separate": Query("", settings[0], batch=separate),
        "shared": Query(shared, settings[0]),
    }
    shared_result = measure(full_execute, variants, expected, warmups, repeats)
    shared_result["plans"] = {k: client.plans(v) for k, v in variants.items()}
    client.raw("DROP VIEW events")
    # Complete buckets are independently reconstructed outside the timed region.
    counts = {}
    for i in range(size):
        if i % 5 in (0, 4):
            key = (i // 8192, i % 16)
            counts[key] = counts.get(key, 0) + 1
    bucket_oracle = [[b, g, n] for (b, g), n in sorted(counts.items())]

    def aggregation(table):
        return f"SELECT intDiv(id,8192) AS bucket,tenant,count() AS n FROM {table} WHERE position(lowerUTF8(E),'attack')>0 GROUP BY bucket,tenant ORDER BY bucket,tenant"

    prep_begin = len(prep)
    execute(
        "CREATE TABLE hp_cached ENGINE=MergeTree ORDER BY (bucket,tenant) AS "
        + aggregation("hp_raw")
    )
    cached = measured(
        client,
        {
            "fresh": Query(aggregation("hp_raw")),
            "cached": Query(
                "SELECT bucket,tenant,n FROM hp_cached ORDER BY bucket,tenant"
            ),
        },
        bucket_oracle,
        warmups,
        repeats,
    )
    cached["preparation"] = prep[prep_begin:]
    prep_begin = len(prep)
    for table in ["hp_plain", "hp_append"]:
        execute(
            f"CREATE TABLE {table}(id UInt64,tenant UInt8,E String) ENGINE=MergeTree ORDER BY id"
        )
    execute(
        "CREATE TABLE hp_aggregate(bucket UInt64,tenant UInt8,n UInt64) ENGINE=SummingMergeTree ORDER BY (bucket,tenant)"
    )
    execute(
        "CREATE MATERIALIZED VIEW hp_append_mv TO hp_aggregate AS SELECT intDiv(id,8192) AS bucket,tenant,count() AS n FROM hp_append WHERE position(lowerUTF8(E),'attack')>0 GROUP BY bucket,tenant"
    )
    try:
        split = size * 9 // 10
        for table in ["hp_plain", "hp_append"]:
            for condition in [f"id<{split}", f"id>={split}"]:
                execute(
                    f"INSERT INTO {table} SELECT id,tenant,E FROM hp_raw WHERE {condition}"
                )
        incremental = measured(
            client,
            {
                "fresh": Query(aggregation("hp_append")),
                "maintained": Query(
                    "SELECT bucket,tenant,sum(n) FROM hp_aggregate GROUP BY bucket,tenant ORDER BY bucket,tenant"
                ),
            },
            bucket_oracle,
            warmups,
            repeats,
        )
        incremental["preparation"] = prep[prep_begin:]
    finally:
        client.raw("DROP VIEW IF EXISTS hp_append_mv")
    # Deliberate replay demonstrates why append-once state cannot be promoted globally.
    execute(
        "CREATE TABLE hp_input(id UInt64,bucket Int64,g String) ENGINE=MergeTree ORDER BY id"
    )
    execute(
        "CREATE TABLE hp_state(bucket Int64,g String,n UInt64) ENGINE=SummingMergeTree ORDER BY (bucket,g)"
    )
    execute(
        "CREATE MATERIALIZED VIEW hp_mv TO hp_state AS SELECT bucket,g,count() AS n FROM hp_input GROUP BY bucket,g"
    )
    try:
        execute(
            "INSERT INTO hp_input VALUES (1,100,'alice'),(2,100,'alice'),(3,110,'bob')"
        )
        raw = "SELECT bucket,g,count() FROM (SELECT DISTINCT id,bucket,g FROM hp_input) GROUP BY bucket,g ORDER BY bucket,g"
        state = (
            "SELECT bucket,g,sum(n) FROM hp_state GROUP BY bucket,g ORDER BY bucket,g"
        )
        initial = client.rows(raw)[0]
        equivalent(client.rows(state)[0], initial)
        execute("INSERT INTO hp_input VALUES (1,100,'alice')")
        replay = {"fresh": client.rows(raw)[0], "state": client.rows(state)[0]}
        if replay["fresh"] == replay["state"]:
            raise UnsupportedProfile("Replay counterexample unexpectedly disappeared")
        # Isolate late-arrival behavior from the replay counterexample.
        execute("TRUNCATE TABLE hp_input")
        execute("TRUNCATE TABLE hp_state")
        execute(
            "INSERT INTO hp_input VALUES (1,100,'alice'),(2,100,'alice'),(3,110,'bob')"
        )
        execute("INSERT INTO hp_input VALUES (4,100,'alice')")
        late = {
            "fresh": client.rows(raw)[0],
            "state": client.rows(state)[0],
            "published_before_late": initial,
        }
        equivalent(late["state"], late["fresh"])
        late["live_state_matches_fresh"] = True
        late["published_output_requires_update"] = late["fresh"] != initial
        expired = client.rows(
            raw.replace(
                "GROUP BY bucket,g ORDER", "WHERE bucket>=110 GROUP BY bucket,g ORDER"
            )
        )[0]
        active_state = client.rows(
            state.replace(
                "GROUP BY bucket,g ORDER", "WHERE bucket>=110 GROUP BY bucket,g ORDER"
            )
        )[0]
        equivalent(active_state, expired)
        lifecycle = {
            "append_once": "equivalent",
            "replay": replay,
            "late_arrival": late,
            "expiry": {
                "fresh_active": expired,
                "unexpired_state": client.rows(state)[0],
                "state_with_explicit_window": active_state,
                "expired_rows_still_stored": True,
            },
            "promotion": "refused: replay double counting; late results require a publication-update contract and expiry requires an explicit read window/retention policy",
        }
    finally:
        client.raw("DROP VIEW IF EXISTS hp_mv")
    return {
        "rows": size,
        "layout": layout,
        "normalization": normalized,
        "shared_full_results": shared_result,
        "preaggregated": cached,
        "incremental_append_once": incremental,
        "incremental_lifecycle": lifecycle,
        "state_preparation": prep[len(layout["preparation"]) :],
    }
