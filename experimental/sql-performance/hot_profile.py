"""Owned hot-path diagnostics. All query samples retain their exact result gate."""

import hashlib, json, os, subprocess, time, uuid
from contextlib import contextmanager
from services import Services, ServiceError
from execution import admit, execute
from conversion import error_record


class ProfiledServices(Services):
    @contextmanager
    def diagnostics(self, record):
        """Collect evidence before service teardown without masking a failed sample."""
        failed = False
        try:
            yield
        except BaseException:
            failed = True
            raise
        finally:
            record["http_requests"] = self.requests
            try:
                record["query_counters"] = self.counters()
            except Exception as error:
                record["query_counters"] = {
                    "status": "unavailable",
                    "causes": error_record(error),
                }
                if not failed:
                    raise

    def __init__(self, output):
        super().__init__(output)
        self.last_request = None
        self.extra_settings = {}
        self.audit_prefix = "rsigma-hot-audit-" + uuid.uuid4().hex + "-"
        self.requests = []

    def ch_query(self, sql, rows=None):
        settings = {
            "max_threads": "2",
            "max_memory_usage": str(1024**3),
            "max_execution_time": "60",
            "max_query_size": str(1024**2),
            "use_query_cache": "0",
            "use_query_condition_cache": "0",
            "use_uncompressed_cache": "0",
            "enable_filesystem_cache": "0",
            "log_queries": "1",
            "log_queries_probability": "1",
            "log_profile_events": "1",
        }
        settings.update(self.extra_settings)
        query_id = self.audit_prefix + uuid.uuid4().hex
        settings["query_id"] = query_id
        started = time.perf_counter_ns()
        response = self.session.post(
            self.ch,
            params=settings if rows is None else dict(settings, query=sql),
            data=sql.encode() if rows is None else rows,
            timeout=90,
        )
        elapsed = time.perf_counter_ns() - started
        if response.status_code != 200:
            raise ServiceError(
                "Antalya HTTP "
                + str(response.status_code)
                + ": "
                + response.text[:5000]
            )
        record = {
            "query_id": query_id,
            "request_ns": elapsed,
            "response_header_ns": int(response.elapsed.total_seconds() * 1e9),
            "response_bytes": len(response.content),
            "sql_sha256": hashlib.sha256(sql.encode()).hexdigest(),
        }
        if "X-ClickHouse-Summary" in response.headers:
            record["server_summary"] = json.loads(
                response.headers["X-ClickHouse-Summary"]
            )
        self.last_request = record
        self.requests.append(record)
        return response.text

    def rows(self, sql):
        return json.loads(self.ch_query(sql + " FORMAT JSON"))["data"]

    def topology(self):
        result = {
            "load": os.getloadavg(),
            "parts": self.rows(
                "SELECT name,rows,marks,data_compressed_bytes,data_uncompressed_bytes FROM system.parts WHERE active AND database=currentDatabase() AND table='events' ORDER BY name"
            ),
            "merges": self.rows(
                "SELECT elapsed,num_parts,progress,memory_usage FROM system.merges WHERE database=currentDatabase() AND table='events'"
            ),
        }
        result["cpu"] = {}
        for engine in ["ch", "es"]:
            result["cpu"][engine] = {}
            for name in ["cpu.max", "cpu.stat", "memory.current", "memory.events"]:
                p = subprocess.run(
                    [
                        "docker",
                        "exec",
                        self.prefix + "-" + engine,
                        "cat",
                        "/sys/fs/cgroup/" + name,
                    ],
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                result["cpu"][engine][name] = {
                    "exit": p.returncode,
                    "value": p.stdout,
                    "error": p.stderr,
                }
        return result

    def counters(self):
        self.ch_query("SYSTEM FLUSH LOGS")
        result = self.rows(
            "SELECT query_id,log_comment,query_duration_ms,read_rows,read_bytes,result_rows,result_bytes,memory_usage,ProfileEvents FROM system.query_log WHERE type='QueryFinish' AND (startsWith(query_id,'"
            + self.audit_prefix
            + "') OR startsWith(log_comment,'"
            + self.audit_prefix
            + "')) ORDER BY event_time_microseconds"
        )
        return {"status": "available", "rows": result}

    def processors(self, ids):
        try:
            self.ch_query("SYSTEM FLUSH LOGS")
            columns = self.rows("DESCRIBE TABLE system.processors_profile_log")
            rows = self.rows(
                "SELECT query_id,name,sum(elapsed_us) AS elapsed_us,sum(input_wait_elapsed_us) AS input_wait_us,sum(output_wait_elapsed_us) AS output_wait_us,sum(input_rows) AS input_rows,sum(output_rows) AS output_rows FROM system.processors_profile_log WHERE query_id IN ("
                + ",".join("'" + x + "'" for x in ids)
                + ") GROUP BY query_id,name ORDER BY query_id,name"
            )
            return {
                "status": "available",
                "columns": columns,
                "rows": rows,
                "scope": "Processor intervals can overlap; do not sum them into a server wall duration.",
            }
        except ServiceError as error:
            return {"status": "unavailable", "reason": str(error)}


def traced_execute(services, case, route, compiled, identities=False):
    actual, timing = execute(services, case, route, compiled, identities)
    if route.endswith("_ch"):
        timing["http"] = dict(services.last_request)
    return actual, timing


def measure(services, case, queries, oracle, warmups=2, repeats=7):
    if not queries or warmups < 0 or repeats < 1:
        raise ValueError(
            "Nonempty routes, nonnegative warmups and positive repeats required"
        )
    unique = {}
    aliases = {}
    signatures = {}
    for label, (route, compiled) in queries.items():
        key = json.dumps(
            (
                "ch" if route.endswith("_ch") else route,
                compiled["queries"],
                dict(compiled.get("settings", [])),
            ),
            sort_keys=True,
        )
        if key in signatures:
            aliases[label] = signatures[key]
        else:
            signatures[key] = label
            unique[label] = (route, compiled)
    labels = list(unique)
    samples = {k: [] for k in labels}
    order = []
    for i in range(warmups + repeats):
        shift = i % len(labels)
        current = labels[shift:] + labels[:shift]
        order.append(current)
        for label in current:
            route, compiled = unique[label]
            try:
                actual, timing = traced_execute(services, case, route, compiled)
                admit(actual, oracle)
            except Exception as error:
                error.measurement = {
                    "route": label,
                    "phase": "warmup" if i < warmups else "sample",
                    "iteration": i,
                    "samples": samples,
                    "order": order,
                    "aliases": aliases,
                    "expected": oracle,
                }
                raise
            if i >= warmups:
                samples[label].append(timing)
    return {
        "queries": unique,
        "aliases": aliases,
        "expected": oracle,
        "warmups": warmups,
        "repeats": repeats,
        "order": order,
        "samples": samples,
    }


NATIVE = {
    "numeric": "Value>=4",
    "numeric_float": "toFloat64(Value)>=4.5",
    "numeric_list": "Value IN (2,4)",
    "numeric_mixed_list": "Value IN (2,4)",
    "numeric_negated_list": "Value NOT IN (2,4)",
    "numeric_all_list": "false",
    "redundant_range": "Value>=4 AND Value<=8",
    "contradictory_range": "false",
    "duplicate_all": "Value=4",
    "dead_branch": "Value=8",
    "mixed_short": "Value IN (2,4,8)",
    "contains": "position(lowerUTF8(E),'attack')>0",
    "equal": "lowerUTF8(E)='attack'",
    "array_member": "has(arrayMap(x->lowerUTF8(x),Tags),'red')",
}


def native(case):
    if case.kind == "detection":
        sql = "SELECT * FROM events WHERE " + NATIVE[case.name]
    else:
        aggregate = "count()" if case.kind == "event_count" else "uniqExact(Value)"
        sql = f"SELECT toInt64(100000000) AS correlation_bucket, User, {aggregate} AS {case.kind} FROM events WHERE position(lowerUTF8(E),'attack')>0 AND `@timestamp`>=toDateTime64(100,6,'UTC') AND `@timestamp`<=toDateTime64(108,6,'UTC') GROUP BY User HAVING {case.kind}>=1"
    return {
        "queries": [sql],
        "settings": [],
        "warnings": [],
        "scope": "Diagnostic only: fixed fixture, unique occurrences, declared scalar types/ASCII strings and one complete event-time bucket; not a general replacement for Sigma SQL.",
    }


def native_transport(services, case, queries, expected, warmups=2, repeats=7):
    selected = {
        k: v
        for k, v in queries.items()
        if k in ["new_generic", "new_qualified", "pysigma_ch", "native"]
    }
    labels = list(selected)
    commands = []
    tags = []
    for i in range(warmups + repeats):
        shift = i % len(labels)
        for label in labels[shift:] + labels[:shift]:
            compiled = selected[label][1]
            (query,) = compiled["queries"]
            tag = services.audit_prefix + "native-" + str(i) + "-" + label
            settings = dict(compiled.get("settings", []))
            settings.update(
                log_comment="'" + tag + "'", log_queries="1", log_profile_events="1"
            )
            commands.append(
                "SELECT count() FROM ("
                + query
                + ") SETTINGS "
                + ",".join(k + "=" + v for k, v in settings.items())
                + " FORMAT TSV;"
            )
            tags.append(
                {
                    "iteration": i,
                    "label": label,
                    "log_comment": tag,
                    "measured": i >= warmups,
                }
            )
    argv = [
        "docker",
        "exec",
        "-i",
        services.prefix + "-ch",
        "clickhouse",
        "client",
        "--multiquery",
        "--time",
        "--max_threads",
        "2",
        "--max_memory_usage",
        str(1024**3),
        "--max_execution_time",
        "60",
        "--max_query_size",
        str(1024**2),
        "--use_query_cache",
        "0",
        "--use_query_condition_cache",
        "0",
        "--use_uncompressed_cache",
        "0",
        "--enable_filesystem_cache",
        "0",
    ]
    p = subprocess.run(
        argv, input="\n".join(commands), capture_output=True, text=True, timeout=120
    )
    if p.returncode:
        raise ServiceError("Native transport: " + p.stderr)
    actual = [int(x) for x in p.stdout.splitlines()]
    admit(actual, [expected] * len(tags))
    timings = [float(x) for x in p.stderr.splitlines() if x.strip()]
    if len(timings) != len(tags):
        raise ValueError("Unexpected native timing count: " + p.stderr)
    for tag, elapsed in zip(tags, timings):
        tag["client_seconds"] = elapsed
    return {
        "samples": tags,
        "scope": "One native client process inside the server container; per-query client times exclude process startup. Shares its CPU quota and bypasses HTTP/bridge/JSON; diagnostic, not equivalent deployment throughput.",
    }
