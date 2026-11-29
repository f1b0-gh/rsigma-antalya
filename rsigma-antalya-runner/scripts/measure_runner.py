#!/usr/bin/env python3
"""Measure fresh Runner processes against the disposable Antalya bearer fixture.

The owned synthetic view, server and compilation are outside the timed process.
This reports RSS observations, not allocation bounds or LO restart qualification.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

STAGING = 8 * 1024 * 1024


def validate(report, mode, rows, workers):
    expected = dict(mode=mode, rows=rows, workers=workers, final_staged_bytes=0,
                    final_slots=workers if mode == 'drop' else 0,
                    verified_rows=rows * workers if mode == 'success' else 0,
                    terminal_verified=True, capacity_checked=True,
                    retained_result_checked=mode == 'success',
                    results_unpublishable=mode != 'success')
    if any(type(report.get(k)) is not type(v) or report[k] != v for k, v in expected.items()):
        raise ValueError('result does not establish the selected lifecycle contract')
    peak = report.get('peak_staged_bytes')
    if type(peak) is not int or not 0 < peak <= STAGING:
        raise ValueError('staging charge exceeds the selected bound or never became occupied')
    terminal = report.get('terminal')
    # Discarding a response can end the original query with NETWORK_ERROR
    # before KILL arrives. Only a receipt-bound proof permits this outcome.
    allowed = {'Succeeded'} if mode == 'success' else {'Succeeded', 'Cancelled', 'Failed'}
    if not isinstance(terminal, list) or len(terminal) != workers or any(
            not isinstance(v, str) or v not in allowed for v in terminal):
        raise ValueError('original terminal proof is missing or has an unexpected outcome')
    uncertain = report.get('cancellation_uncertain')
    reconciled = report.get('reconciled')
    if (type(uncertain) is not int or type(reconciled) is not int
            or not 0 <= uncertain <= workers or reconciled != uncertain
            or (mode in ('success', 'drop') and uncertain != 0)):
        raise ValueError('uncertain cancellation was not reconciled against the original owner')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output-parent', type=Path, required=True)
    parser.add_argument('--mode', choices=('success', 'limit', 'cancel', 'drop'))
    parser.add_argument('--workers', type=int, choices=(1, 2))
    parser.add_argument('--repeats', type=int, choices=(1, 2, 3), default=3)
    args = parser.parse_args()
    parent = args.output_parent.absolute()
    if (not parent.is_dir() or parent.stat().st_uid != os.getuid()
            or any(p.is_symlink() for p in (parent, *parent.parents))):
        parser.error('output parent must be owned and without symlinks')
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error('build the executable before measuring')
    for key in ('ANTALYA_TEST_URL', 'ANTALYA_TEST_TOKEN', 'ANTALYA_TEST_CONTAINER'):
        if not os.environ.get(key):
            parser.error('run under the owned bearer fixture')
    container = os.environ['ANTALYA_TEST_CONTAINER']
    if not container.startswith('antalya-rs-') or not all(c.isalnum() or c == '-' for c in container):
        parser.error('expected an owned bearer fixture')
    work = Path(tempfile.mkdtemp(prefix='runner-memory-', dir=parent))
    print(f'Artifacts: {work}', flush=True)
    shutil.copy2(__file__, work / 'measure_runner.py')
    binary = work / 'measure_runner'
    shutil.copy2(args.binary.resolve(), binary)
    with binary.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    database = 'rsigma_memory_' + secrets.token_hex(8)
    environment = dict(os.environ, RSIGMA_MEMORY_DATABASE=database)
    report = dict(format='rsigma-runner-memory-v1', binary_sha256=digest,
                  engine='26.6.8.20004.altinityantalya', staging_bytes=STAGING,
                  batch_bytes=4 * 1024 * 1024, max_attempt_bytes=1024 * 1024 * 1024,
                  profile='dev, debug=0, incremental=false; current-thread Tokio; default TLS',
                  measurement='GNU time maximum process RSS KiB, server and build excluded',
                  selected_mode=args.mode, selected_workers=args.workers,
                  repetitions=args.repeats, runs=[])
    (work / 'environment.json').write_text(json.dumps({
        'meminfo': Path('/proc/meminfo').read_text(),
        'loadavg': Path('/proc/loadavg').read_text(),
    }, indent=2) + '\n')

    def sql(value):
        return subprocess.run(['docker', 'exec', '-i', container, 'clickhouse-client',
                        '--max_threads', '1', '--multiquery'], input=value, text=True,
                       capture_output=True, check=True, timeout=60).stdout

    try:
        # Fixed bounded source and a small per-row delay make partial-consumption
        # cases useful without retaining a million rows in the client or fixture.
        sql(f"CREATE DATABASE {database}; CREATE VIEW {database}.events AS "
            "SELECT number, if(sleepEachRow(0.000001)=0, repeat('x',128),'') AS payload "
            "FROM numbers(1000000)")
        cases = [('success', rows, workers) for rows in (0, 1000, 8000) for workers in (1, 2)]
        cases += [(mode, 1000000, workers) for mode in ('limit', 'cancel', 'drop') for workers in (1, 2)]
        cases = [(mode, rows, workers) for mode, rows, workers in cases
                 if (args.mode is None or mode == args.mode)
                 and (args.workers is None or workers == args.workers)]
        for repeat in range(args.repeats):
            ordered = cases[repeat:] + cases[:repeat]
            for mode, rows, workers in ordered:
                name = f'{repeat}-{mode}-{rows}-{workers}'
                timing = work / f'{name}.time.json'
                with (work / f'{name}.stdout').open('w') as out, (work / f'{name}.stderr').open('w') as err:
                    result = subprocess.run([
                        '/usr/bin/time', '-f',
                        '{"rss_kib":%M,"wall_seconds":%e,"user_seconds":%U,"system_seconds":%S,"exit":%x}',
                        '-o', str(timing), str(binary), mode, str(rows), str(workers),
                    ], stdout=out, stderr=err, env=environment, timeout=180)
                if result.returncode:
                    raise RuntimeError(f'{name} failed; inspect the retained stderr')
                content = json.loads((work / f'{name}.stdout').read_text())
                validate(content, mode, rows, workers)
                measured = json.loads(timing.read_text())
                if measured['exit'] != 0:
                    raise RuntimeError(f'{name} has a failed timing result')
                report['runs'].append(dict(repeat=repeat, result=content, timing=measured))
                (work / 'results.json').write_text(json.dumps(report, indent=2) + '\n')
                print(f'{name}: {measured["rss_kib"]} KiB', flush=True)
    except Exception:
        try:
            errors = sql("SYSTEM FLUSH LOGS; SELECT query_id,type,exception_code,"
                         "substring(exception,1,1024) AS error FROM system.query_log "
                         "WHERE type IN ('ExceptionBeforeStart','ExceptionWhileProcessing') "
                         "ORDER BY event_time_microseconds DESC LIMIT 8 FORMAT JSONEachRow")
            (work / 'server-errors.jsonl').write_text(errors)
        except subprocess.SubprocessError as error:
            (work / 'server-errors-unavailable.txt').write_text(type(error).__name__)
        raise
    finally:
        sql(f'DROP DATABASE IF EXISTS {database} SYNC')


if __name__ == '__main__':
    main()
