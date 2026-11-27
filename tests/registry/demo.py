#!/usr/bin/env python3
"""Exercise local Git -> Lookout PG -> prepared SQL using disposable fixtures.

The caller supplies a dedicated PostgreSQL fixture container and compiled trusted
host consoles. This is not a deployed authorization or throughput qualification.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
IDS = ["11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222", "33333333-3333-4333-8333-333333333333"]
IMAGE = "altinityinfra/clickhouse-server:2821-26.8.34.20001.altinityantalya"


def run(args, *, env=None, data=None, cwd=None, success=True, expected_error=None):
    result = subprocess.run([str(arg) for arg in args], input=data, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, env=env, cwd=cwd, timeout=90)
    if success and result.returncode:
        raise RuntimeError(f"{args[0]} failed: {result.stderr.decode(errors='replace')}")
    if not success and result.returncode == 0:
        raise RuntimeError("expected refusal succeeded")
    if expected_error is not None and result.stderr.decode().strip() != expected_error:
        raise RuntimeError(f"unexpected refusal: {result.stderr.decode(errors='replace')}")
    return result.stdout


def run_container(command, container, data):
    try:
        return run(command, data=data)
    finally:
        cleanup = subprocess.run(["docker", "rm", "-f", container], stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
        if cleanup.returncode and b"No such container" not in cleanup.stderr:
            raise RuntimeError(f"fixture cleanup failed: {cleanup.stderr.decode(errors='replace')}")


def write(path, value):
    path.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lookout-admin", type=Path, required=True)
    parser.add_argument("--runner-prepare", type=Path, required=True)
    parser.add_argument("--pg-container", required=True)
    parser.add_argument("--tmp-root", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--sql", action="store_true", help="also execute on the pinned Antalya local engine")
    args = parser.parse_args()
    # This console deliberately accepts only the dedicated fixture database.
    url = os.environ.get("LOOKOUT_DATABASE_URL", "")
    from urllib.parse import urlparse
    parsed = urlparse(url)
    if parsed.hostname not in ("127.0.0.1", "localhost") or parsed.path != "/lookout_registry_demo":
        parser.error("LOOKOUT_DATABASE_URL must address loopback/lookout_registry_demo")
    if not args.pg_container.startswith("lookout-registry-"):
        parser.error("use an owned lookout-registry-* PostgreSQL container")
    tmp = args.tmp_root
    if (not tmp.is_absolute() or tmp.resolve() != tmp or not tmp.is_dir()
            or tmp.stat().st_uid != os.getuid() or tmp.parts[1:3] != ("tmp", "lookout")):
        parser.error("--tmp-root must be an owned non-symlink /tmp/lookout/<run> directory")
    actor, team = str(uuid.uuid4()), str(uuid.uuid4())
    tenant = "registry_demo_" + uuid.uuid4().hex
    env = dict(os.environ, LOOKOUT_REGISTRY_ACTOR=actor)
    admin = lambda *cmd, **kw: run([args.lookout_admin, *cmd], env=env, **kw)
    admin("migrate")
    scope = {"tenant": tenant, "environment": "production", "pipeline": "syslog"}
    sql = f"""INSERT INTO lookout.actor(id,issuer,subject,display_name) VALUES ('{actor}','registry-demo','{actor}','Local fixture');
INSERT INTO lookout.team(id,name) VALUES ('{team}','Registry fixture');
INSERT INTO lookout.membership(team_id,actor_id) VALUES ('{team}','{actor}');
INSERT INTO lookout.registry_tenant(tenant,team_id) VALUES ('{tenant}','{team}');
INSERT INTO lookout.registry_scope(tenant,environment,pipeline) VALUES ('{tenant}','production','syslog');
INSERT INTO lookout.registry_manager(tenant,team_id,actor_id) VALUES ('{tenant}','{team}','{actor}');
"""
    run(["docker", "exec", "-i", args.pg_container, "psql", "-v", "ON_ERROR_STOP=1", "-U", parsed.username, "-d", "lookout_registry_demo"], data=sql.encode())
    report = {"fixture": "local-git-lookout-pg-registry-v1", "tenant": tenant, "sql_executed": args.sql}
    with tempfile.TemporaryDirectory(prefix="registry-demo-", dir=tmp) as directory:
        work = Path(directory)
        repo = work / "rules"
        repo.mkdir()
        rules = "---\n".join(f"title: Rule {i}\nid: {id_}\nlogsource: {{category: test}}\ndetection: {{s: {{E: a}}, condition: s}}\n" for i, id_ in enumerate(IDS[:2]))
        rules += f"---\ntitle: Repeated\nid: {IDS[2]}\ngenerate: true\ncorrelation: {{type: event_count, rules: [{IDS[0]}], group-by: [User], timespan: 10s, condition: {{gte: 2}}}}\n"
        (repo / "rules.yml").write_text(rules)
        run(["jj", "git", "init", "--colocate", repo])
        run(["jj", "describe", "-m", "Synthetic registry detection and correlation rules"], cwd=repo)
        commit = run(["jj", "log", "--no-graph", "-r", "@", "-T", "commit_id"], cwd=repo).decode().strip()
        settings = {"compiler": list(hashlib.sha256(args.runner_prepare.read_bytes()).digest()), "origin": 0, "cadence": 10_000_000, "allowed_lateness": 0, "page_limit": 1, "session_history": None}
        source = {"version": 1, "source": {"dataset": "events", "tenant": tenant, "tenant_field": "tenant", "event_id": "id", "timestamp": "ts", "sources": [{"database": "fixture", "table": "sealed", "version": {"kind": "sealed_hot", "table_uuid": "00000000-0000-0000-0000-000000000001"}, "columns": {"id": "String", "ts": "DateTime64(6,'UTC')", "tenant": "String", "E": "String", "User": "Nullable(String)"}}]}, "window": {"from": 0, "to": 10_000_000, "history": 10_000_000, "scan_from": -10_000_000, "as_of": 9_999_999}}
        config = write(work / "config.json", {"scope": scope, "settings": settings, "source": source, "catalogue": hashlib.sha256(b"").hexdigest()})
        scope_path = write(work / "scope.json", scope)
        context = work / "context.json"
        context.write_bytes(run([args.runner_prepare, "context", config]))
        def build(label):
            snapshot = work / f"{label}-snapshot.json"
            snapshot.write_bytes(admin("snapshot", tenant, "production", "syslog", "300"))
            package = work / f"{label}-package.json"
            run(["python3", ROOT / "scripts/registry.py", "--repo", repo, "--commit", commit, "--scope", scope_path, "--context", context, "--snapshot", snapshot, "--output", package, "rules.yml"])
            digest = hashlib.sha256(package.read_bytes()).hexdigest()
            prepared = json.loads(run([args.runner_prepare, "prepare", config, package, digest]))
            assert prepared["package_id"] == digest
            return package, prepared
        base, baseline = build("baseline")
        now = int(time.time())
        exception = write(work / "exception.json", {"id": "admin-actions", "revision": 1, "tenant": tenant, "environment": None, "pipeline": "syslog", "rule_commit": commit, "rule_ids": [IDS[0]], "filter_yaml": f"title: Administrative exception\nlogsource: {{category: test}}\nfilter: {{rules: [{IDS[0]}], allowed: {{User: admin}}, condition: not allowed}}\n", "valid_from": now - 1, "valid_until": now + 240, "reason": "Synthetic approved administrative events"})
        proposed = json.loads(admin("propose", "propose-1", "0", exception))
        approved = json.loads(admin("approve", tenant, "approve-1", str(proposed["generation"]), "admin-actions", "1"))
        active, prepared = build("exception")
        desired = json.loads(admin("desire", "desire-1", "0", active))
        before = json.loads(admin("status", tenant, "production", "syslog"))
        assert before["acknowledged"] is None
        # The host has completely prepared the exact bytes before acknowledgement.
        acknowledgement = json.loads(admin("ack", tenant, "production", "syslog", "ack-1", str(desired["generation"]), prepared["package_id"]))
        retained = admin("retained", tenant, "production", "syslog", prepared["package_id"])
        assert retained == active.read_bytes()
        report.update(commit=commit, baseline=baseline, prepared=prepared, desired=desired, acknowledgement=acknowledgement)
        if args.sql:
            setup = f"""CREATE DATABASE fixture; CREATE TABLE fixture.sealed (id String, ts DateTime64(6,'UTC'), tenant String, E String, User Nullable(String)) ENGINE=Memory;
INSERT INTO fixture.sealed VALUES ('admin1',1,'{tenant}','a','admin'),('admin2',2,'{tenant}','a','admin'),('bob',3,'{tenant}','a','bob'),('missing',4,'{tenant}','a',NULL),('unmatched',5,'{tenant}','b','admin'),('other-tenant',6,'other','a','bob');
"""
            def execute(artifact):
                results = {}
                for query in artifact["queries"]:
                    params = [f"--param_{key}={value}" for key, value in query["parameters"].items()]
                    container = "rsigma-registry-" + uuid.uuid4().hex
                    command = ["docker", "run", "--name", container, "-i", "--network", "none", "--cpus", "2", "--memory", "2g", "--entrypoint", "clickhouse", IMAGE, "local", "--path", "/tmp/registry-qualification", "--multiquery", "--max_threads", "2", *params]
                    output = run_container(command, container, (setup + query["sql"] + " FORMAT JSONEachRow;\n").encode())
                    results[query["rule_id"]] = [json.loads(row) for row in output.splitlines() if row]
                return results
            normal, filtered = execute(baseline), execute(prepared)
            assert [len(normal[id_]) for id_ in IDS] == [4, 4, 1], normal
            assert [len(filtered[id_]) for id_ in IDS] == [2, 4, 0], filtered
            assert {row["id"] for row in filtered[IDS[0]]} == {"bob", "missing"}
            report["sql_results"] = {"baseline": normal, "exception": filtered}
        revoked = json.loads(admin("revoke", tenant, "revoke-1", str(approved["generation"]), "admin-actions", "1"))
        admin("ack", tenant, "production", "syslog", "stale-ack", str(desired["generation"]), prepared["package_id"], success=False, expected_error="Registry generation changed")
        # Rebuild the original Git rules with current PostgreSQL state; never
        # resurrect the old lease or copy state across incompatible predicates.
        rollback, rollback_prepared = build("rollback")
        assert rollback_prepared["state_compatibility_id"] == baseline["state_compatibility_id"]
        assert rollback_prepared["state_compatibility_id"] != prepared["state_compatibility_id"]
        desired_rollback = json.loads(admin("desire", "rollback-1", str(desired["generation"]), rollback))
        admin("ack", tenant, "production", "syslog", "rollback-ack", str(desired_rollback["generation"]), rollback_prepared["package_id"])
        report.update(revocation=revoked, rollback=rollback_prepared, final_status=json.loads(admin("status", tenant, "production", "syslog")))
    report["temporary_git_repository_removed"] = not work.exists()
    args.report.parent.mkdir(parents=True, exist_ok=True)
    write(args.report, report)
    print(json.dumps({"report": str(args.report), "sql_executed": args.sql, "temporary_git_repository_removed": report["temporary_git_repository_removed"]}))


if __name__ == "__main__":
    main()
