#!/usr/bin/env python3
"""Run the prepared Rust benchmark inside the owned Antalya/Iceberg fixtures.

Set RSIGMA_CORRELATION_BENCH_ROWS before starting iceberg_fixture.py. This child
adds query counters, binary identity and capture-time workspace hashes to the
Rust report. Workspace hashes do not identify the sources used to build an
independently supplied executable; retain its immutable build manifest separately.
No database mutations except flushing the owned fixture's query log.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time


def build_provenance(profile, result):
    actual = result.get('build', {}).get('debug_assertions')
    if not isinstance(actual, bool) or actual != (profile == 'test'):
        raise ValueError('Binary build flags do not match the requested profile')
    return {'profile': profile, 'debug_assertions': actual}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--build-profile', choices=['test', 'release'], default='test')
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    report = output/'runner.json'
    binary = args.binary.resolve()
    root = Path(__file__).resolve().parents[2]
    container = os.environ['ANTALYA_TEST_CONTAINER']
    if not re.fullmatch(r'antalya-rs-[0-9a-f]{12}', container):
        raise ValueError('Expected owned fixture container')
    provenance = dict(binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                      engine=os.environ['ANTALYA_TEST_VERSION'], host_start=os.getloadavg(),
                      requested_build_profile=args.build_profile, workspace_sources_at_capture={})
    for directory in [root/'rsigma-antalya-runner/src', root/'rsigma-antalya-runner/tests/correlation_batch_live', root/'local/upstream/rsigma/crates/rsigma-convert/src']:
        for path in directory.rglob('*.rs'):
            provenance['workspace_sources_at_capture'][str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
    for path in [Path(__file__).resolve(), root/'rsigma-antalya-runner/tests/correlation_batch_live.rs', root/'rsigma-antalya-runner/scripts/iceberg_fixture.py', root/'rsigma-antalya-runner/Cargo.lock', root/'upstream.lock.json']:
        provenance['workspace_sources_at_capture'][str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
    (output/'provenance.json').write_text(json.dumps(provenance, indent=2)+'\n')
    began_us = time.time_ns() // 1000
    command = [str(binary), 'complete_runner_shared_scan_benchmark', '--ignored', '--nocapture', '--test-threads=1']
    completed = subprocess.run(command, check=False,
                              env=dict(os.environ, RSIGMA_CORRELATION_BENCH_REPORT=str(report)))
    if completed.returncode:
        # The report may be incomplete on failure. Preserve the owned server's
        # original diagnostic before the fixture removes its container.
        failure_sql = "SYSTEM FLUSH LOGS; SELECT query_id,type,exception_code,exception,query,memory_usage,ProfileEvents,Settings FROM system.query_log WHERE type IN ('ExceptionBeforeStart','ExceptionWhileProcessing') AND initial_user='fixture' FORMAT JSON"
        failure = subprocess.run(['docker','exec','-i',container,
                                  'clickhouse-client','--multiquery'],input=failure_sql,
                                 text=True,capture_output=True,timeout=30)
        (output/'failure-counters.json').write_text(failure.stdout)
        (output/'failure-counters.stderr').write_text(failure.stderr)
        raise subprocess.CalledProcessError(completed.returncode, command)
    result = json.loads(report.read_text())
    provenance['build'] = build_provenance(args.build_profile, result)
    ids = [query for sample in result['samples'] for query in sample['query_ids']]
    if not ids or any(not re.fullmatch(r'[0-9a-f-]{36}', query) for query in ids):
        raise ValueError('Unexpected benchmark query IDs')
    sql = "SYSTEM FLUSH LOGS; SELECT query_id,event_time_microseconds,query_start_time_microseconds,query_duration_ms,read_rows,read_bytes,result_rows,memory_usage,ProfileEvents,Settings FROM system.query_log WHERE type='QueryFinish' AND query_id IN (" + ','.join("'"+query+"'" for query in ids) + ') FORMAT JSON'
    for _ in range(10):
        response = subprocess.run(['docker','exec','-i',container,'clickhouse-client','--multiquery'],input=sql,text=True,capture_output=True,check=True,timeout=30)
        counters = json.loads(response.stdout)
        if set(ids) <= {row['query_id'] for row in counters['data']}:
            break
        time.sleep(1)
    else:
        raise ValueError('Missing measured query counters')
    (output/'counters.json').write_text(json.dumps(counters,indent=2)+'\n')
    control_sql = "SELECT query_id,event_time_microseconds,query_start_time_microseconds,type,query_duration_ms,exception_code,query FROM system.query_log WHERE type != 'QueryStart' AND initial_user='fixture' AND event_time_microseconds>=fromUnixTimestamp64Micro("+str(began_us)+") AND (startsWith(query,'SYSTEM FLUSH LOGS') OR startsWith(query,'SELECT countIf(type =')) ORDER BY event_time_microseconds FORMAT JSON"
    controls = subprocess.run(['docker','exec',container,'clickhouse-client','--query',control_sql],
                              text=True,capture_output=True,check=True,timeout=30)
    (output/'control-counters.json').write_text(controls.stdout)
    memory_sql = "SELECT name,value FROM system.server_settings WHERE name IN ('max_server_memory_usage','max_server_memory_usage_to_ram_ratio') FORMAT JSON"
    provenance['server_memory_policy'] = json.loads(subprocess.run(
        ['docker','exec',container,'clickhouse-client','--query',memory_sql],
        text=True,capture_output=True,check=True,timeout=30).stdout)['data']
    provenance['query_log_flush_interval_ms'] = int(subprocess.run(
        ['docker','exec',container,'clickhouse','extract-from-config',
         '--config-file','/var/lib/clickhouse/preprocessed_configs/config.xml',
         '--key','query_log.flush_interval_milliseconds'],
        text=True,capture_output=True,check=True,timeout=30).stdout.strip())
    provenance['host_end'] = os.getloadavg()
    provenance['container'] = json.loads(subprocess.run(['docker','inspect',container,'--format','{{json .HostConfig}}'],text=True,capture_output=True,check=True,timeout=30).stdout)
    (output/'provenance.json').write_text(json.dumps(provenance,indent=2)+'\n')


if __name__ == '__main__':
    main()
