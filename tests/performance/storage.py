"""Identical logical rows, explicit physical mappings and ingestion checks."""

import hashlib
import json
from cases import event

DDL = """CREATE TABLE events (id UInt64, `@timestamp` DateTime64(6,'UTC'), E String, E_case String, User String, Value Int64, Tags Array(String), Optional Nullable(String), Flag Bool) ENGINE=MergeTree ORDER BY id"""
MAPPING = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "refresh_interval": "-1",
        "index.queries.cache.enabled": False,
        "index.requests.cache.enable": False,
    },
    "mappings": {
        "dynamic": "strict",
        "properties": {
            "id": {"type": "long"},
            "@timestamp": {"type": "date"},
            "E": {
                "type": "keyword",
                "fields": {"caseless": {"type": "keyword", "normalizer": "lowercase"}},
            },
            "Tags": {
                "type": "keyword",
                "fields": {"caseless": {"type": "keyword", "normalizer": "lowercase"}},
            },
            "E_case": {"type": "keyword"},
            "User": {"type": "keyword"},
            "Value": {"type": "long"},
            "Optional": {"type": "keyword"},
            "Flag": {"type": "boolean"},
        },
    },
}


def ingest(services, size, rows=None):
    services.ch_query("DROP TABLE IF EXISTS events")
    services.ch_query(DDL)
    services.es_request("DELETE", "/rsigma-bench?ignore_unavailable=true")
    services.es_request("PUT", "/rsigma-bench", MAPPING)
    digest = hashlib.sha256()
    batch = []
    count = 0

    def flush():
        if not batch:
            return
        lines = [
            json.dumps(row, separators=(",", ":"), sort_keys=True) + "\n"
            for row in batch
        ]
        payload = "".join(lines).encode()
        digest.update(payload)
        services.ch_query("INSERT INTO events FORMAT JSONEachRow", payload)
        bulk = "".join(
            json.dumps({"index": {"_id": str(row["id"])}}, separators=(",", ":"))
            + "\n"
            + line
            for row, line in zip(batch, lines)
        ).encode()
        result = services.es_request("POST", "/rsigma-bench/_bulk", raw=bulk)
        if result.get("errors"):
            raise ValueError(
                "Elasticsearch bulk ingestion reported item errors: "
                + json.dumps(result)[:3000]
            )
        if len(result["items"]) != len(batch):
            raise ValueError("Bulk item count mismatch")
        batch.clear()

    for row in rows if rows is not None else (event(i) for i in range(size)):
        batch.append(row)
        count += 1
        if len(batch) == 2000:
            flush()
    flush()
    if count != size:
        raise ValueError("Generated row count mismatch")
    services.es_request("POST", "/rsigma-bench/_refresh")
    es = services.es_request("GET", "/rsigma-bench/_count")
    ch = json.loads(
        services.ch_query(
            "SELECT count() AS n, uniqExact(id) AS identities FROM events FORMAT JSON"
        )
    )["data"][0]
    if es["count"] != size or int(ch["n"]) != size or int(ch["identities"]) != size:
        raise ValueError("Ingestion count/identity mismatch")
    return {
        "rows": size,
        "logical_rows_sha256": digest.hexdigest(),
        "ch_counts": ch,
        "es_counts": es,
        "ch_storage": json.loads(
            services.ch_query(
                "SELECT sum(data_compressed_bytes) AS compressed_bytes,sum(data_uncompressed_bytes) AS uncompressed_bytes FROM system.parts WHERE active AND database=currentDatabase() AND table='events' FORMAT JSON"
            )
        )["data"],
        "es_storage": services.es_request("GET", "/rsigma-bench/_stats/store,docs")[
            "indices"
        ]["rsigma-bench"]["primaries"],
    }
