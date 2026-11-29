#!/usr/bin/env python3
"""Add two owned static swarm workers to the bearer + Iceberg fixture.

The child exports its ten durable data-attempt IDs. Verify worker completion,
forwarded identity and actual reads, then remove only the resources owned here.
This qualifies static membership, not Keeper discovery or production isolation.
"""
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
import uuid

IMAGE = 'altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf'
VERSION = '26.6.8.20004.altinityantalya'


def command(args, *, sql=None, check=True):
    result = subprocess.run(args, input=sql, text=True, capture_output=True, timeout=120)
    if check and result.returncode:
        raise RuntimeError(f'Fixture command failed: {args[:3]}: {result.stderr}')
    return result


def query(node, sql):
    return command(['docker', 'exec', '-i', node, 'clickhouse-client',
                    '--max_threads', '1', '--multiquery'], sql=sql).stdout.strip()


def main():
    initiator = os.environ['ANTALYA_TEST_CONTAINER']
    if not initiator.startswith('antalya-rs-') or not all(c.isalnum() or c == '-' for c in initiator):
        raise RuntimeError('Expected owned sibling bearer fixture')
    parent = Path('/tmp/rsigma/implementation')
    if parent.is_symlink() or parent.stat().st_uid != os.getuid():
        raise RuntimeError('Unsafe project fixture directory')
    work = Path(tempfile.mkdtemp(prefix='swarm-', dir=parent))
    info = json.loads(command(['docker', 'inspect', initiator]).stdout)[0]
    networks = [n for n in info['NetworkSettings']['Networks'] if n.startswith('rsigma-ice-')]
    if len(networks) != 1:
        raise RuntimeError('Expected one owned Iceberg network')
    workers = [networks[0] + '-worker' + str(n) for n in (1, 2)]
    if query(initiator, 'SELECT version()') != VERSION or info['Config']['Image'] != IMAGE:
        raise RuntimeError('Initiator version/image drift')
    cluster = '<remote_servers><rsigma_swarm><secret>' + secrets.token_hex(32) + '</secret>'
    cluster += ''.join('<shard><replica><host>' + node + '</host><port>9000</port></replica></shard>' for node in workers)
    cluster += '</rsigma_swarm></remote_servers>'
    config = work / 'swarm.xml'
    config.write_text('<clickhouse>' + cluster + '</clickhouse>')
    config.chmod(0o600)
    worker_config = work / 'worker.xml'
    worker_config.write_text('''<clickhouse><listen_host>0.0.0.0</listen_host>
<max_server_memory_usage>600000000</max_server_memory_usage>
<background_schedule_pool_size>8</background_schedule_pool_size>
<background_message_broker_schedule_pool_size>2</background_message_broker_schedule_pool_size>
<background_distributed_schedule_pool_size>2</background_distributed_schedule_pool_size>
<mark_cache_size>16777216</mark_cache_size><uncompressed_cache_size>16777216</uncompressed_cache_size>
<metric_log><schema_type>transposed</schema_type><table>metric_log_compact</table></metric_log>
<query_log><flush_interval_milliseconds>100</flush_interval_milliseconds></query_log>''' + cluster + '</clickhouse>')
    # Parent directory stays private; the container's clickhouse user needs read access.
    worker_config.chmod(0o644)
    remote = '/etc/clickhouse-server/config.d/rsigma-swarm-' + secrets.token_hex(6) + '.xml'
    started = []
    installed = False
    try:
        for node in workers:
            command(['docker', 'run', '-d', '--name', node, '--hostname', node,
                     '--network', networks[0], '--memory', '1g', '--memory-swap', '1g', '--cpus', '1',
                     '--tmpfs', '/var/lib/clickhouse:rw,size=384m',
                     '--tmpfs', '/var/log/clickhouse-server:rw,size=64m',
                     '-e', 'CLICKHOUSE_SKIP_USER_SETUP=1',
                     '-v', f'{worker_config}:/etc/clickhouse-server/config.d/worker.xml:ro', IMAGE])
            started.append(node)
            for _ in range(60):
                result = command(['docker', 'exec', node, 'clickhouse-client', '-q', 'SELECT version()'], check=False)
                if result.returncode == 0:
                    if result.stdout.strip() != VERSION:
                        raise RuntimeError('Worker version drift')
                    break
                time.sleep(1)
            else:
                raise RuntimeError('Worker did not become ready')
            # Shared cluster secret forwards the initial authenticated principal.
            # Worker credentials are random and never passed to the child.
            query(node, "CREATE USER team_dmz IDENTIFIED WITH sha256_password BY '" + secrets.token_hex(32)
                  + "'; GRANT SELECT,S3,CREATE TEMPORARY TABLE ON *.* TO team_dmz;")
        command(['docker', 'cp', str(config), initiator + ':' + remote])
        installed = True
        command(['docker', 'exec', initiator, 'chmod', '644', remote])
        query(initiator, 'SYSTEM RELOAD CONFIG')
        ids_path = work / 'query-ids.json'
        env = dict(os.environ, RSIGMA_TEST_SWARM='rsigma_swarm', RSIGMA_SWARM_QUERY_IDS=str(ids_path))
        result = subprocess.run(sys.argv[1:], env=env, timeout=600)
        if result.returncode:
            return result.returncode
        with ids_path.open('rb') as stream:
            raw = stream.read(8193)
        if len(raw) > 8192:
            raise RuntimeError('Query identity artifact exceeds bound')
        ids = json.loads(raw)
        if not isinstance(ids, list) or len(ids) != 10 or any(not isinstance(v, str) or str(uuid.UUID(v)) != v for v in ids) or len(set(ids)) != 10:
            raise RuntimeError('Expected ten distinct canonical attempt UUIDs')
        quoted = ','.join("'" + v + "'" for v in ids)
        proof = {'image': IMAGE, 'version': VERSION, 'membership': 'static', 'query_ids': ids, 'workers': {}}
        for node in workers:
            output = query(node, 'SYSTEM FLUSH LOGS; SELECT initial_user,user,initial_query_id,is_initial_query,'
                           'type,read_rows,result_rows,exception_code FROM system.query_log '
                           f'WHERE initial_query_id IN ({quoted}) ORDER BY event_time_microseconds LIMIT 129 FORMAT JSONEachRow')
            rows = [json.loads(line) for line in output.splitlines()]
            proof['workers'][node] = rows
        # Keep observations even when a proof assertion fails.
        (work / 'proof.json').write_text(json.dumps(proof, indent=2) + '\n')
        completed = set()
        for rows in proof['workers'].values():
            if not rows or len(rows) > 128:
                raise RuntimeError('Missing or excessive worker query-log records')
            if any(row['initial_user'] != 'team_dmz' or row['user'] != 'team_dmz' or row['is_initial_query'] != 0 or row['exception_code'] != 0 for row in rows):
                raise RuntimeError('Worker identity or execution failure')
            finished = [row for row in rows if row['type'] == 'QueryFinish']
            completed.update(row['initial_query_id'] for row in finished if row['read_rows'] > 0)
            if sum(row['read_rows'] for row in finished) == 0:
                raise RuntimeError('Worker completed no actual data reads')
        if completed != set(ids):
            raise RuntimeError('A generated attempt has no successful worker data-read evidence')
        print('Verified ten generated attempts and data reads on both workers:', work, flush=True)
        return 0
    finally:
        for node in started:
            result = command(['docker', 'logs', '--tail', '150', node], check=False)
            (work / (node + '.log')).write_text(result.stdout + result.stderr)
            command(['docker', 'rm', '-fv', node], check=False)
        if installed:
            command(['docker', 'exec', initiator, 'rm', '-f', remote], check=False)
            command(['docker', 'exec', initiator, 'clickhouse-client', '-q', 'SYSTEM RELOAD CONFIG'], check=False)
        config.unlink(missing_ok=True)
        worker_config.unlink(missing_ok=True)
        print('Swarm fixture artifacts:', work, flush=True)


if __name__ == '__main__':
    raise SystemExit(main())
