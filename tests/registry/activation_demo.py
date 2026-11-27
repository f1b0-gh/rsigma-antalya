#!/usr/bin/env python3
"""Real PostgreSQL/compiler qualification with explicit synthetic actor bindings."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from registry_activation import ActivationError, Bridge, canonical, command, read_active


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lookout-admin", type=Path, required=True)
    parser.add_argument("--runner-prepare", type=Path, required=True)
    parser.add_argument("--pg-container", required=True)
    parser.add_argument("--tmp-root", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    url = urlparse(os.environ.get("LOOKOUT_DATABASE_URL", ""))
    if url.hostname != "127.0.0.1" or url.path != "/lookout_registry_activation":
        parser.error("requires dedicated loopback/lookout_registry_activation database")
    tmp = args.tmp_root
    if (not tmp.is_absolute() or tmp.resolve() != tmp or not tmp.is_dir()
            or tmp.stat().st_uid != os.getuid() or tmp.parts[1:3] != ("tmp", "lookout")):
        parser.error("--tmp-root must be owned non-symlink /tmp/lookout/<run>")
    actor, approver, team, alert, case, query, evidence = [str(uuid.uuid4()) for _ in range(7)]
    tenant = "activation_" + uuid.uuid4().hex
    os.environ["LOOKOUT_REGISTRY_ACTOR"] = actor
    command([args.lookout_admin, "migrate"])
    def sql(statement):
        process = subprocess.run(["docker", "exec", "-i", args.pg_container, "psql", "-v", "ON_ERROR_STOP=1",
            "-U", url.username, "-d", "lookout_registry_activation"], input=statement.encode(),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
        if process.returncode:
            raise RuntimeError(process.stderr.decode())
        return process.stdout
    # These are fixture bindings, not assertions that production human or LO/GNAP
    # authority can be derived from request bodies or example commands.
    sql(f"""INSERT INTO lookout.actor(id,issuer,subject,display_name) VALUES
        ('{actor}','activation-fixture','{actor}','Synthetic tester'),
        ('{approver}','activation-fixture','{approver}','Synthetic human approver');
    INSERT INTO lookout.team(id,name) VALUES('{team}','Synthetic registry team');
    INSERT INTO lookout.membership(team_id,actor_id) VALUES('{team}','{actor}'),('{team}','{approver}');
    INSERT INTO lookout.registry_tenant(tenant,team_id) VALUES('{tenant}','{team}');
    INSERT INTO lookout.registry_scope(tenant,environment,pipeline) VALUES('{tenant}','production','syslog');
    INSERT INTO lookout.registry_manager(tenant,team_id,actor_id) VALUES('{tenant}','{team}','{actor}'),('{tenant}','{team}','{approver}');
    INSERT INTO lookout.registry_human_approver(tenant,actor_id) VALUES('{tenant}','{approver}');
    INSERT INTO lookout.alert_reference(id,team_id,source,external_id,revision,title) VALUES('{alert}','{team}','synthetic','event-1','1','Synthetic alert');
    INSERT INTO lookout.investigation(id,team_id,alert_id,title,created_by) VALUES('{case}','{team}','{alert}','Synthetic case','{actor}');
    INSERT INTO lookout.query_execution(id,investigation_id,actor_id,sql,source,policy,scope,rows,digest,completion)
        VALUES('{query}','{case}','{actor}','synthetic fixture','{{}}','{{}}','{{}}','[{{"id":"event-1"}}]','fixture','confirmed');
    INSERT INTO lookout.evidence(id,investigation_id,query_id,actor_id,label,rows,digest)
        VALUES('{evidence}','{case}','{query}','{actor}','Synthetic evidence','[{{"id":"event-1"}}]','fixture');""")
    refused = []
    def refusal(label, function, expected):
        try: function()
        except ActivationError as exc:
            if expected not in str(exc): raise
            refused.append(label)
        else: raise AssertionError("expected refusal: " + label)
    with tempfile.TemporaryDirectory(prefix="activation-", dir=tmp) as directory:
        work = Path(directory); repo = work / "rules"; repo.mkdir()
        rule_id = "11111111-1111-4111-8111-111111111111"
        (repo / "rules.yml").write_text(f"title: Synthetic administrative actions\nid: {rule_id}\nlogsource: {{category: test}}\ndetection: {{s: {{E: a}}, condition: s}}\n")
        command(["jj", "git", "init", "--colocate", repo])
        subprocess.run(["jj", "describe", "-m", "Synthetic registry activation qualification"], cwd=repo, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        commit = subprocess.run(["jj", "log", "--no-graph", "-r", "@", "-T", "commit_id"], cwd=repo,
                                check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.decode().strip()
        scope = {"tenant": tenant, "environment": "production", "pipeline": "syslog"}
        settings = {"compiler": list(hashlib.sha256(args.runner_prepare.read_bytes()).digest()), "origin": 0,
            "cadence": 10_000_000, "allowed_lateness": 0, "page_limit": 10, "session_history": None}
        source = {"version": 1, "source": {"dataset": "events", "tenant": tenant, "tenant_field": "tenant", "event_id": "id", "timestamp": "ts", "sources": [{"database": "fixture", "table": "sealed", "version": {"kind": "sealed_hot", "table_uuid": "00000000-0000-0000-0000-000000000001"}, "columns": {"id": "String", "ts": "DateTime64(6,'UTC')", "tenant": "String", "E": "String", "User": "Nullable(String)"}}]}, "window": {"from": 0, "to": 10_000_000, "history": 10_000_000, "scan_from": -10_000_000, "as_of": 9_999_999}}
        config_path = work / "runner.json"
        config_path.write_bytes(canonical({"scope": scope, "settings": settings, "source": source, "catalogue": hashlib.sha256(b"").hexdigest()}))
        config = {"scope": scope, "state_dir": str(work / "active"), "repo": str(repo), "commit": commit,
            "paths": ["rules.yml"], "runner_prepare": str(args.runner_prepare), "runner_config": str(config_path),
            "lookout_admin": str(args.lookout_admin), "lease_seconds": 8, "refresh_margin_seconds": 4}
        bridge = Bridge(config)
        initial = bridge.tick()
        now = int(time.time())
        proposal = {"investigation_id": case, "expected_case_revision": 1, "evidence_id": evidence,
            "disposition": "benign_positive", "reason": "Synthetic attributed administrative event",
            "exception": {"id": "admin-actions", "revision": 1, "tenant": tenant, "environment": None,
                "pipeline": "syslog", "rule_commit": commit, "rule_ids": [rule_id],
                "filter_yaml": f"title: Administrative exception\nlogsource: {{category: test}}\nfilter: {{rules: [{rule_id}], allowed: {{User: admin}}, condition: not allowed}}\n",
                "valid_from": now - 1, "valid_until": now + 240, "reason": "Synthetic test candidate"}}
        proposal_path = work / "proposal.json"; proposal_path.write_bytes(canonical(proposal))
        proposed = bridge.propose("propose", 0, proposal_path)
        assert bridge.propose("propose", 0, proposal_path) == proposed
        refusal("approval before test", lambda: bridge.approve("early-approval", 1, proposal_path), "conflicts")
        assert json.loads(bridge.scoped("snapshot", 8))["exceptions"] == []
        changed = dict(proposal); changed["exception"] = dict(proposal["exception"], revision=2)
        changed_path = work / "stale-case.json"; changed_path.write_bytes(canonical(changed))
        refusal("stale investigation revision", lambda: bridge.propose("stale-case", 1, changed_path), "conflicts")
        future = dict(proposal)
        future["exception"] = dict(proposal["exception"], valid_from=now + 60)
        future_path = work / "future.json"; future_path.write_bytes(canonical(future))
        refusal("test cannot skip inactive candidate", lambda: bridge.test("future-test", 1, future_path), "must apply")
        outside = dict(proposal)
        outside["exception"] = dict(proposal["exception"], environment="other")
        outside_path = work / "outside.json"; outside_path.write_bytes(canonical(outside))
        refusal("test cannot skip other-scope candidate", lambda: bridge.test("outside-test", 1, outside_path), "must apply")
        tested = bridge.test("tested", 1, proposal_path)
        assert tested["generation"] == 2
        refusal("automated actor cannot approve", lambda: bridge.approve("auto-approval", 2, proposal_path), "denied")
        os.environ["LOOKOUT_REGISTRY_ACTOR"] = approver
        approved = bridge.approve("human-approval", 2, proposal_path)
        os.environ["LOOKOUT_REGISTRY_ACTOR"] = actor
        active = bridge.tick()
        assert active["registry_generation"] == approved["generation"]
        assert active["state_compatibility_id"] != initial["state_compatibility_id"]
        assert len(json.loads(Path(active["package_path"]).read_bytes())["snapshot"]["exceptions"]) == 1
        # Tick at the refresh boundary using the real PostgreSQL wall clock.
        wait = active["valid_until"] - bridge.margin - time.time() + 0.1
        if wait > 0: time.sleep(wait)
        refreshed = bridge.tick()
        assert refreshed["package_id"] != active["package_id"]
        assert int(time.time()) < active["valid_until"]
        assert refreshed["state_compatibility_id"] == active["state_compatibility_id"]
        # Crash after manifest switch/lost ack reply: remove manifest and reconcile
        # exact retained bytes without allocating a new desired generation.
        bridge.active.unlink()
        recovered = bridge.tick()
        assert recovered["desired_generation"] == refreshed["desired_generation"]
        current = bridge.status()
        revoked = json.loads(bridge.admin("revoke", tenant, "revoke", current["registry_generation"], "admin-actions", 1))
        refusal("stale acknowledgement after revocation", lambda: bridge.scoped("ack", "stale-ack",
            recovered["desired_generation"], recovered["package_id"]), "generation changed")
        rolled_back = bridge.tick()
        assert rolled_back["state_compatibility_id"] == initial["state_compatibility_id"]
        assert rolled_back["registry_generation"] == revoked["generation"]
        # Host admission uses only the local manifest/artifact and rejects expiry.
        refusal("exact lease expiry", lambda: read_active(bridge.active, rolled_back["valid_until"]), "outside its lease")
        report = {"fixture": "synthetic-lookout-pg-analyst-activation", "tenant": tenant,
            "proposed": proposed, "tested": tested, "approved": approved,
            "initial": initial, "active": active, "refreshed": refreshed, "recovered": recovered,
            "revoked": revoked, "rollback": rolled_back, "expected_refusals": refused,
            "limits": ["synthetic identities, source, investigation and evidence", "compiler test, not historical quality qualification",
                       "local file-host activation, not deployed LO/GNAP or remote worker authority"]}
    report["temporary_rules_and_activation_removed"] = not work.exists()
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"report": str(args.report), "expected_refusals": refused, "cleanup": not work.exists()}))


if __name__ == "__main__":
    main()
