#!/usr/bin/env python3
"""Run the prepared Rust benchmark inside the owned Antalya/Iceberg fixtures.

Set RSIGMA_CORRELATION_BENCH_ROWS before starting iceberg_fixture.py. This child
adds query counters and source/build provenance to the Rust end-to-end report.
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--binary', required=True, type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    report = output/'runner.json'
    binary = args.binary.resolve()
    root = Path(__file__).resolve().parents[2]
    provenance = dict(binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                      engine=os.environ['ANTALYA_TEST_VERSION'], host_start=os.getloadavg(),
                      build='Cargo test profile; debug=0; incremental=false', sources={})
    for directory in [root/'rsigma-antalya-runner/src', root/'rsigma-antalya-runner/tests/correlation_batch_live', root/'local/upstream/rsigma/crates/rsigma-convert/src']:
        for path in directory.rglob('*.rs'):
            provenance['sources'][str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
    for path in [Path(__file__).resolve(), root/'rsigma-antalya-runner/tests/correlation_batch_live.rs', root/'rsigma-antalya-runner/scripts/iceberg_fixture.py', root/'rsigma-antalya-runner/Cargo.lock', root/'upstream.lock.json']:
        provenance['sources'][str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
    (output/'provenance.json').write_text(json.dumps(provenance, indent=2)+'\n')
    subprocess.run([str(binary), 'complete_runner_shared_scan_benchmark', '--ignored', '--nocapture', '--test-threads=1'],
                   check=True, env=dict(os.environ, RSIGMA_CORRELATION_BENCH_REPORT=str(report)))
    result = json.loads(report.read_text())
    ids = [query for sample in result['samples'] for query in sample['query_ids']]
    if not ids or any(not re.fullmatch(r'[0-9a-f-]{36}', query) for query in ids):
        raise ValueError('Unexpected benchmark query IDs')
    container = os.environ['ANTALYA_TEST_CONTAINER']
    if not re.fullmatch(r'antalya-rs-[A-Za-z0-9-]+', container):
        raise ValueError('Expected owned fixture container')
    sql = "SYSTEM FLUSH LOGS; SELECT query_id,query_duration_ms,read_rows,read_bytes,result_rows,memory_usage,ProfileEvents,Settings FROM system.query_log WHERE type='QueryFinish' AND query_id IN (" + ','.join("'"+query+"'" for query in ids) + ') FORMAT JSON'
    for _ in range(10):
        response = subprocess.run(['docker','exec','-i',container,'clickhouse-client','--multiquery'],input=sql,text=True,capture_output=True,check=True,timeout=30)
        counters = json.loads(response.stdout)
        if set(ids) <= {row['query_id'] for row in counters['data']}:
            break
        time.sleep(1)
    else:
        raise ValueError('Missing measured query counters')
    (output/'counters.json').write_text(json.dumps(counters,indent=2)+'\n')
    provenance['host_end'] = os.getloadavg()
    provenance['container'] = json.loads(subprocess.run(['docker','inspect',container,'--format','{{json .HostConfig}}'],text=True,capture_output=True,check=True,timeout=30).stdout)
    (output/'provenance.json').write_text(json.dumps(provenance,indent=2)+'\n')


if __name__ == '__main__':
    main()
