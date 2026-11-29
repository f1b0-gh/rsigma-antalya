#!/usr/bin/env python3
"""Exact identity qualification of synthetic inputs in the evaluator and Antalya."""
import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import time
import sys
import uuid
from generate import HOT_FIELDS, write

DEFAULT_IMAGE = 'altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf'


def audit(actual, expected, correlations=0, events=None):
    wanted = Counter((row['event_id'], row['rule_id']) for row in expected)
    received = Counter((row['event']['event.id'], row['rule_id']) for row in actual if 'event' in row)
    if wanted != received:
        raise AssertionError(f'Identity mismatch: missing={wanted-received}, extra={received-wanted}')
    if any('event' not in row and 'correlation_type' not in row for row in actual):
        raise AssertionError('Unexpected output record shape')
    if events is not None:
        source = {event['event.id']: event for event in events}
        for row in actual:
            if 'event' in row and row['event'] != source.get(row['event']['event.id']):
                raise AssertionError('Returned original event payload differs from input')
    groups = [row for row in actual if 'correlation_type' in row]
    if len(groups) != correlations:
        raise AssertionError(f'Expected {correlations} correlations, got {groups!r}')
    if groups:
        received_groups = Counter((row['rule_id'], tuple(tuple(pair) for pair in row['group_key'])) for row in groups)
        expected_groups = Counter({('25000000-0000-0000-0000-000000000001', (('source.ip', ip),)): 1
                                   for ip in ['192.0.2.1', '192.0.2.2']})
        if received_groups != expected_groups or any(row['aggregated_value'] != 2 for row in groups):
            raise AssertionError(f'Unexpected correlation identity or count: {groups!r}')
    return {'detections': sum(received.values()), 'correlations': len(groups)}


def read(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def daemon(binary, output):
    import socket
    import urllib.request
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
    base = f'http://127.0.0.1:{port}'
    target = output / 'web.daemon.ndjson'
    def status():
        with urllib.request.urlopen(base + '/api/v1/status', timeout=2) as response:
            return json.load(response)
    with (output / 'web.daemon.log').open('w') as log:
        process = subprocess.Popen([str(binary), 'engine', 'daemon', '--config', str(output / 'empty.yml'),
            '-r', str(output / 'web.yml'), '--input', 'http', '--api-addr', f'127.0.0.1:{port}',
            '--include-event', '--emit-detections', '--suppress', '1h', '--timestamp-field', '@timestamp',
            '--output', f'file://{target}'], stdout=log, stderr=log)
        try:
            import urllib.error
            deadline = time.monotonic() + 30
            while True:
                try:
                    status()
                    break
                except (urllib.error.URLError, ConnectionError):
                    if time.monotonic() >= deadline or process.poll() is not None:
                        raise RuntimeError('Daemon failed to become ready')
                    time.sleep(.1)
            lines = (output / 'web.ndjson').read_bytes().splitlines(keepends=True)
            for index in range(0, len(lines), 500):
                batch = lines[index:index + 500]
                request = urllib.request.Request(base + '/api/v1/events', data=b''.join(batch),
                    headers={'Content-Type': 'application/x-ndjson'})
                with urllib.request.urlopen(request, timeout=5) as response:
                    accepted = json.load(response)
                if accepted != {'accepted': len(batch)}:
                    raise AssertionError(f'Incomplete enqueue: {accepted}')
            deadline = time.monotonic() + 30
            while status()['events_processed'] != len(lines):
                if time.monotonic() >= deadline:
                    raise RuntimeError('Daemon did not evaluate all occurrences')
                time.sleep(.1)
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise
        if process.returncode != 0:
            raise subprocess.CalledProcessError(process.returncode, process.args)
    return audit(read(target), read(output / 'web.expected.ndjson'), 2, read(output / 'web.ndjson'))


def execute_engine(image, sql):
    name = 'rsigma-historical-' + uuid.uuid4().hex[:12]
    try:
        return subprocess.run(['docker', 'run', '-i', '--rm', '--name', name, '--network=none', '--cpus=2',
                               '--memory=1536m', '--entrypoint=clickhouse', image, 'local', '--multiquery',
                               '--max_threads=2', '--max_memory_usage=1073741824'],
                              input=sql, text=True, capture_output=True, timeout=120)
    finally:
        original = sys.exception()
        try:
            cleanup = subprocess.run(['docker', 'rm', '-f', '-v', name], capture_output=True, text=True, timeout=30)
            if cleanup.returncode and 'No such container' not in cleanup.stderr:
                raise subprocess.CalledProcessError(cleanup.returncode, cleanup.args, cleanup.stdout, cleanup.stderr)
        except (OSError, subprocess.SubprocessError) as error:
            if original is not None:
                raise BaseExceptionGroup('Engine execution and owned cleanup failed', [original, error])
            raise


def run(binary, output, image):
    manifest = write(output, 101)
    (output / 'empty.yml').write_text('{}\n')
    report = {'scope': 'synthetic functional qualification', 'performance_qualified': False, 'checks': {}}
    for name in ['sudo', 'web']:
        target = output / (name + '.actual.ndjson')
        command = [str(binary), 'engine', 'eval', '--config', str(output / 'empty.yml'),
                   '-r', str(output / (name + '.yml')), '-e', '@' + str(output / (name + '.ndjson')),
                   '--include-event', '--emit-detections', '--suppress', '1h',
                   '--timestamp-field', '@timestamp', '-o', str(target)]
        start = time.monotonic()
        result = subprocess.run(command, check=True, text=True, capture_output=True, timeout=120)
        (output / (name + '.stderr')).write_text(result.stderr)
        check = audit(read(target), read(output / (name + '.expected.ndjson')), 2 * int(name == 'web'),
                      read(output / (name + '.ndjson')))
        check['diagnostic_process_wall_seconds'] = time.monotonic() - start
        report['checks'][name + '_eval'] = check
    report['checks']['web_daemon'] = daemon(binary, output)
    fields = list(read(output / 'sudo.ndjson')[0])
    definitions = ', '.join(f'`{name}` ' + ('Nullable(String)' if name == 'linux.file' else 'String') for name in fields)
    query = subprocess.check_output([str(binary), 'backend', 'convert', '-t', 'clickhouse',
                                    '--without-pipeline', str(output / 'sudo.yml')], text=True, timeout=30)
    (output / 'generated.sql').write_text(query)
    expected_ids = sorted(row['event_id'] for row in read(output / 'sudo.expected.ndjson'))
    for model in ['typed', 'json', 'hybrid']:
        if model == 'typed':
            schema = f'CREATE TABLE security_events ({definitions}) ENGINE=MergeTree ORDER BY (`host.name`, `event.category`);\n'
            payload = (output / 'sudo.ndjson').read_text()
            insert = 'INSERT INTO security_events FORMAT JSONEachRow\n' + payload + '\n'
        else:
            hot_definitions = ', '.join(f'`{field}` ' + ('Nullable(String)' if field == 'linux.file' else 'String') for field in HOT_FIELDS)
            hot = ', ' + hot_definitions if model == 'hybrid' else ''
            order = '(`host.name`, `event.category`)' if model == 'hybrid' else 'tuple()'
            schema = f'CREATE TABLE physical (data JSON{hot}) ENGINE=MergeTree ORDER BY {order};\n'
            projections = ', '.join(f'CAST(data.{name}, \'{"Nullable(String)" if name == "linux.file" else "String"}\') AS `{name}`' for name in fields)
            if model == 'hybrid':
                projections = ', '.join('`' + field + '`' if field in HOT_FIELDS else
                    f"CAST(data.{field}, 'String') AS `{field}`" for field in fields)
            schema += f'CREATE VIEW security_events AS SELECT {projections} FROM physical;\n'
            payload = ''.join(json.dumps(dict({'data': row}, **({key: row[key] for key in HOT_FIELDS} if model == 'hybrid' else {}))) + '\n' for row in read(output / 'sudo.ndjson'))
            insert = 'INSERT INTO physical FORMAT JSONEachRow\n' + payload + '\n'
        sql = schema + insert + query.rstrip().rstrip(';') + ' FORMAT JSONEachRow;\n'
        sql += "SELECT count() AS rows, countIf(`linux.file` IS NULL) AS null_files, countIf(`event.outcome` = '') AS empty_outcomes FROM security_events FORMAT JSONEachRow;\n"
        (output / (model + '.sql')).write_text(sql)
        result = execute_engine(image, sql)
        (output / (model + '.stdout')).write_text(result.stdout)
        (output / (model + '.stderr')).write_text(result.stderr)
        result.check_returncode()
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        if sorted(row['event.id'] for row in rows[:-1]) != expected_ids:
            raise AssertionError(f'{model}: exact event identity mismatch')
        counts = {key: int(value) for key, value in rows[-1].items()}
        if counts != {'rows': 101, 'null_files': 17, 'empty_outcomes': 1}:
            raise AssertionError(f'{model}: storage mapping mismatch {counts}')
        report['checks'][model] = dict(counts, matches=len(expected_ids))
    report['status'] = 'passed'
    (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--image', default=DEFAULT_IMAGE)
    args = parser.parse_args()
    try:
        run(args.binary.resolve(), args.output.resolve(), args.image)
    except BaseException as error:
        if args.output.is_dir():
            (args.output / 'failure.json').write_text(json.dumps({'status': 'failed', 'error': repr(error)}, indent=2) + '\n')
        raise
