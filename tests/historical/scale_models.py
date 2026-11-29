#!/usr/bin/env python3
"""Amplify the retained 101-event fixture inside Antalya, with bounded owned storage."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import uuid
from generate import HOT_FIELDS, write
from run import DEFAULT_IMAGE


def expected(rows):
    cycles, remainder = divmod(rows, 101)
    return {'rows': rows, 'matches': cycles * 21 + min(remainder, 21),
            'null_files': cycles * 17 + max(0, min(remainder - 21, 17)),
            'empty_outcomes': cycles + int(remainder > 100)}


def sql_for(binary, fixture, rows):
    event = json.loads((fixture / 'sudo.ndjson').read_text().splitlines()[0])
    fields = list(event)
    definitions = ', '.join(f'`{field}` ' + ('Nullable(String)' if field == 'linux.file' else 'String') for field in fields)
    sql = f"CREATE TABLE base ({definitions}, ordinal UInt64 MATERIALIZED toUInt64(substring(`event.id`, 6))) ENGINE=Memory;\n"
    names = ', '.join('`' + field + '`' for field in fields)
    sql += f"INSERT INTO base ({names}) SELECT {names} FROM file('/inputs/sudo.ndjson', 'JSONEachRow', '{definitions}');\n"
    projections = []
    for field in fields:
        if field == 'event.id':
            value = "concat('sudo-', toString(number))"
        elif field in ('linux.file', 'process.command_line'):
            value = f"concat(b.`{field}`, ' #', toString(intDiv(number, 101)))"
        else:
            value = f'b.`{field}`'
        projections.append(f'{value} AS `{field}`')
    sql += f"CREATE VIEW amplified AS SELECT {', '.join(projections)} FROM numbers({rows}) n INNER JOIN base b ON modulo(n.number, 101) = b.ordinal;\n"
    json_map = ', '.join(f"'{field}', `{field}`" for field in fields)
    representation = f"CAST(toJSONString(map({json_map})), 'JSON')"
    json_fields = ', '.join(f"CAST(data.{field}, '{'Nullable(String)' if field == 'linux.file' else 'String'}') AS `{field}`" for field in fields)
    for model in ['typed', 'json', 'hybrid']:
        if model == 'typed':
            sql += f'CREATE TABLE typed ({definitions}) ENGINE=MergeTree ORDER BY (`host.name`, `event.category`, `event.id`);\n'
            sql += f'INSERT INTO typed SELECT {names} FROM amplified;\n'
            sql += 'CREATE VIEW security_typed AS SELECT * FROM typed;\n'
        elif model == 'json':
            sql += 'CREATE TABLE json (`@timestamp` String, data JSON) ENGINE=MergeTree ORDER BY `@timestamp`;\n'
            sql += f'INSERT INTO json SELECT `@timestamp`, {representation} FROM amplified;\n'
            sql += f'CREATE VIEW security_json AS SELECT {json_fields} FROM json;\n'
        else:
            hot_definitions = ', '.join(f'`{field}` ' + ('Nullable(String)' if field == 'linux.file' else 'String') for field in HOT_FIELDS)
            hot_names = ', '.join('`' + field + '`' for field in HOT_FIELDS)
            hybrid_projection = ', '.join('`' + field + '`' if field in HOT_FIELDS else
                f"CAST(data.{field}, 'String') AS `{field}`" for field in fields)
            sql += f'CREATE TABLE hybrid ({hot_definitions}, data JSON) ENGINE=MergeTree ORDER BY (`host.name`, `event.category`);\n'
            sql += f'INSERT INTO hybrid SELECT {hot_names}, {representation} FROM amplified;\n'
            sql += f'CREATE VIEW security_hybrid AS SELECT {hybrid_projection} FROM hybrid;\n'
        query = subprocess.check_output([str(binary), 'backend', 'convert', '-t', 'clickhouse',
                    '-p', str(Path(__file__).resolve().parents[1] / 'performance/detection-count.yml'),
                    '-O', f'table=security_{model}', str(fixture / 'sudo.yml')], text=True, timeout=30)
        query = query.strip().rstrip(';')
        sql += f"SELECT '{model}' AS model, matches FROM ({query}) FORMAT JSONEachRow;\n"
        sql += f"SELECT '{model}' AS model, count() AS rows, countIf(`linux.file` IS NULL) AS null_files, countIf(`event.outcome` = '') AS empty_outcomes FROM security_{model} FORMAT JSONEachRow;\n"
        sql += f"SELECT '{model}' AS plan_for FORMAT JSONEachRow;\nEXPLAIN indexes=1 SELECT count() FROM security_{model} WHERE `host.name` = 'db02-prod' AND `event.category` = 'file' FORMAT JSONEachRow;\n"
    sql += "SELECT table AS storage_model, sum(rows) AS rows, sum(data_compressed_bytes) AS compressed_bytes, sum(bytes_on_disk) AS disk_bytes FROM system.parts WHERE active AND table IN ('typed', 'json', 'hybrid') GROUP BY table FORMAT JSONEachRow;\n"
    return sql


def storage_bytes(storage):
    total = 0
    for path in storage.rglob('*'):
        try:
            if path.is_file():
                total += path.stat().st_size
        except FileNotFoundError:
            # MergeTree merges can replace a part between directory enumeration and stat.
            continue
    return total


def cleanup_profile(process, name, storage):
    errors = []
    # Stop the Docker client before removal so an interrupted stdin write cannot
    # leave that client creating/starting a container after the cleanup lookup.
    if process is not None and process.poll() is None:
        try:
            process.kill()
            process.wait(timeout=10)
        except (OSError, subprocess.SubprocessError) as error:
            errors.append(error)
    removed = False
    try:
        cleanup = subprocess.run(['docker', 'rm', '-f', '-v', name], capture_output=True, text=True, timeout=30)
        if cleanup.returncode and 'No such container' not in cleanup.stderr:
            raise subprocess.CalledProcessError(cleanup.returncode, cleanup.args, cleanup.stdout, cleanup.stderr)
        removed = True
    except (OSError, subprocess.SubprocessError) as error:
        errors.append(error)
    if removed:
        try:
            shutil.rmtree(storage)
        except OSError as error:
            errors.append(error)
    if errors:
        raise ExceptionGroup('Owned scale cleanup failed', errors)


def execute_owned(fixture, output, sql, image, disk_budget, timeout, minimum_free, report,
                  stdout_name='stdout.ndjson', *, query_parameters=None):
    payload = sql.encode()
    (output / 'queries.sql').write_bytes(payload)
    report['query_sha256'] = hashlib.sha256(payload).hexdigest()
    storage = output / 'storage'
    storage.mkdir()
    name = 'rsigma-scale-' + uuid.uuid4().hex[:12]
    command = ['docker', 'run', '-i', '--rm', '--name', name, '--network=none', '--cpus=2',
               '--memory=1536m', '--memory-swap=1536m', '--user', f'{os.getuid()}:{os.getgid()}',
               '--mount', f'type=bind,src={fixture.resolve()},dst=/inputs,readonly',
               '--mount', f'type=bind,src={storage.resolve()},dst=/work', '--entrypoint=clickhouse', image,
               'local', '--path=/work/db', '--multiquery', '--max_threads=2', '--max_memory_usage=1073741824',
               '--max_insert_block_size=100000', '--min_insert_block_size_rows=100000', '--min_insert_block_size_bytes=0']
    if query_parameters:
        command.extend(f'--param_{key}={value}' for key, value in sorted(query_parameters.items()))
        report['query_parameters'] = dict(query_parameters)
    report['container_name'] = name
    started = time.monotonic()
    process = None
    try:
        with (
            tempfile.TemporaryFile(dir=output) as source,
            (output / stdout_name).open('wb') as stdout,
            (output / 'stderr.log').open('wb') as stderr,
        ):
            # Feed exactly the hashed bytes through a private file descriptor. A long
            # stdin pipe write would otherwise bypass storage and timeout polling.
            source.write(payload)
            source.seek(0)
            process = subprocess.Popen(command, stdin=source, stdout=stdout, stderr=stderr)
            while True:
                finished = process.poll() is not None
                used = storage_bytes(storage)
                free = shutil.disk_usage(storage).free
                report['observed_peak_storage_bytes'] = max(report.get('observed_peak_storage_bytes', 0), used)
                report['observed_min_free_bytes'] = min(report.get('observed_min_free_bytes', free), free)
                if used > disk_budget or free < minimum_free:
                    raise OSError(f'Storage admission lost: owned={used}, free={free}')
                if time.monotonic() - started > timeout:
                    raise subprocess.TimeoutExpired(command, timeout)
                if finished:
                    break
                time.sleep(1)
            if process.returncode:
                raise subprocess.CalledProcessError(process.returncode, command)
    finally:
        try:
            cleanup_profile(process, name, storage)
        except ExceptionGroup as error:
            report['cleanup_error'] = repr(error)
            raise


def profile(binary, fixture, output, rows, image, disk_budget, timeout):
    output.mkdir()
    sql = sql_for(binary, fixture, rows)
    report = {'rows_requested': rows, 'expected': expected(rows), 'performance_qualified': False,
              'image_reference': image,
              'limits': {'container_memory': 1536 * 1024**2, 'cpus': 2, 'disk_budget_bytes': disk_budget,
                         'minimum_free_bytes': 1024**3, 'timeout_seconds': timeout},
              'hybrid_hot_fields': list(HOT_FIELDS),
              'schema_scope': 'Nine selected ECS fields; String except nullable file. Not a full numeric/date ECS schema.'}
    started = time.monotonic()
    try:
        execute_owned(fixture, output, sql, image, disk_budget, timeout, 1024**3, report)
        observations = {model: {} for model in ['typed', 'json', 'hybrid']}
        stored = {}
        for line in (output / 'stdout.ndjson').read_text().splitlines():
            row = json.loads(line)
            if 'model' in row:
                model = row.pop('model')
                if observations[model].keys() & row.keys():
                    raise AssertionError('Duplicate model observation')
                observations[model].update({key: int(value) for key, value in row.items()})
            if 'storage_model' in row:
                model = row.pop('storage_model')
                stored[model] = {key: int(value) for key, value in row.items()}
        for model, observed in observations.items():
            if observed != expected(rows):
                raise AssertionError(f'{model} differs from independent oracle: {observed}')
        if set(stored) != set(observations) or any(row['rows'] != rows for row in stored.values()):
            raise AssertionError('Incomplete physical storage observations')
        report.update(status='passed', observations=observations, storage=stored,
                      diagnostic_total_wall_seconds=time.monotonic() - started)
    except BaseException as error:
        report.update(status='failed', error=repr(error))
        raise
    finally:
        (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    return report


def run(binary, output, rows, max_rows, disk_budget, timeout, image):
    if not 101 <= rows <= max_rows <= 50000000 or not 120 <= timeout <= 3600:
        raise ValueError('Require 101 <= rows <= max_rows <= 50M and timeout 120..3600 seconds')
    if not 1024**3 <= disk_budget <= 16 * 1024**3:
        raise ValueError('Disk budget must be between 1 and 16 GiB')
    output.mkdir(parents=True, exist_ok=False)
    fixture = output / 'fixture'
    write(fixture, 101)
    probe_rows = min(rows, 1000000)
    probe = profile(binary, fixture, output / 'probe', probe_rows, image, disk_budget, timeout)
    if rows == probe_rows:
        return probe
    # Doubling observed physical storage allows headroom for different part/merge shapes.
    estimate = 2 * sum(row['disk_bytes'] for row in probe['storage'].values()) * rows // probe_rows
    admission = {'estimated_peak_disk_bytes': estimate, 'disk_budget_bytes': disk_budget,
                 'free_bytes': shutil.disk_usage(output).free, 'probe_rows': probe_rows}
    admission['accepted'] = estimate <= disk_budget and estimate + 1024**3 <= admission['free_bytes']
    (output / 'admission.json').write_text(json.dumps(admission, indent=2) + '\n')
    if not admission['accepted']:
        raise OSError(f'Compressed storage amplification refused: {admission}')
    return profile(binary, fixture, output / 'amplified', rows, image, disk_budget, timeout)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--rows', type=int, default=50000000)
    parser.add_argument('--max-rows', type=int, default=50000000)
    parser.add_argument('--max-disk-bytes', type=int, default=8 * 1024**3)
    parser.add_argument('--timeout-seconds', type=int, default=1200)
    parser.add_argument('--image', default=DEFAULT_IMAGE)
    args = parser.parse_args()
    run(args.binary.resolve(), args.output.resolve(), args.rows, args.max_rows,
        args.max_disk_bytes, args.timeout_seconds, args.image)
