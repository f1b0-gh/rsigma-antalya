#!/usr/bin/env python3
"""Gate 300-rule aggregate execution on the independent synthetic template oracle."""
import argparse
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import time
import sys
import uuid

ROOT = Path(__file__).resolve().parents[2]
IMAGE = 'altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf'


def qualify(dataset, output, image):
    import hashlib
    manifest = json.loads((dataset / 'manifest.json').read_text())
    with (dataset / 'events.ndjson').open('rb') as source:
        if hashlib.file_digest(source, 'sha256').hexdigest() != manifest['sha256']:
            raise ValueError('Dataset differs from retained oracle manifest')
    spec = importlib.util.spec_from_file_location('corpus_export', ROOT / 'scripts/clickhouse-corpus/export.py')
    exporter = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(exporter)
    corpus = exporter.load()
    corpus_digest = hashlib.sha256((ROOT / 'scripts/clickhouse-corpus/corpus.json').read_bytes()).hexdigest()
    if corpus_digest != manifest['source_sha256']:
        raise ValueError('SQL corpus differs from oracle source')
    output.mkdir(parents=True, exist_ok=False)
    files = exporter.render(corpus)
    queries = "SELECT 'input' AS route, '' AS rule_id, count() AS matches FROM detect FORMAT JSONEachRow;\n"
    for name, key in [('all', 'bundle_all.sql'), ('hot', 'bundle_prefiltre.sql'), ('scheduled', 'planifie.sql')]:
        query = '\n'.join(line for line in files[key].splitlines() if not line.startswith('--')).strip().rstrip(';')
        queries += f"SELECT '{name}' AS route, arrayJoin(matched) AS rule_id, count() AS matches FROM ({query}) GROUP BY rule_id ORDER BY rule_id FORMAT JSONEachRow;\n"
    (output / 'queries.sql').write_text(queries)
    name = 'rsigma-corpus-' + uuid.uuid4().hex[:12]
    command = ['docker', 'run', '-i', '--rm', '--name', name, '--network=none', '--cpus=2',
               '--memory=1536m', '--memory-swap=1536m',
               '--mount', f'type=bind,src={dataset.resolve()},dst=/inputs,readonly',
               '--entrypoint=clickhouse', image, 'local',
               '--multiquery', '--max_threads=2', '--max_memory_usage=1073741824',
               '--param_tenant=tenant-a', '--param_wm=2026-11-24 12:00:00', '--param_now=2026-11-24 12:10:00']
    report = {'classification': 'synthetic functional aggregate qualification', 'rows': manifest['rows'],
              'performance_qualified': False, 'container_name': name, 'clocks': 'process includes Docker startup, ingestion and three queries',
              'exclusions': ['No per-occurrence output audit at amplified scale; finite witness suite checks identities.',
                             'No SIEM delivery or controller time in this clock.', 'No quiet-host performance admission.']}
    start = time.monotonic()
    try:
        fields = ['tenant', 'event.id', 'event.kind', '@timestamp', 'ingest_ts', *exporter.FIELDS]
        structure = ', '.join(f'`{field}` ' + ('Nullable(String)' if field in exporter.FIELDS else 'String') for field in fields)
        columns = ', '.join('`' + field + '`' for field in fields)
        ingestion = (f"INSERT INTO detect_ins ({columns}) SELECT {columns} FROM "
                     f"file('/inputs/events.ndjson', 'JSONEachRow', '{structure}');\n")
        (output / 'ingestion.sql').write_text(ingestion)
        with (output / 'stderr.log').open('wb') as stderr, (output / 'results.ndjson').open('wb') as stdout:
            subprocess.run(command, input=(files['schema.sql'] + ingestion + queries).encode(),
                           stdout=stdout, stderr=stderr, check=True, timeout=300)
        actual = {route: {} for route in ['all', 'hot', 'scheduled']}
        input_rows = None
        for line in (output / 'results.ndjson').read_text().splitlines():
            row = json.loads(line)
            if row['route'] == 'input':
                if input_rows is not None:
                    raise AssertionError('Duplicate input cardinality observation')
                input_rows = int(row['matches'])
                continue
            if row['rule_id'] in actual[row['route']]:
                raise AssertionError('Duplicate aggregate rule identity')
            actual[row['route']][row['rule_id']] = int(row['matches'])
        if input_rows != manifest['rows']:
            raise AssertionError(f'Input cardinality differs: {input_rows} versus {manifest["rows"]}')
        report['observed_input_rows'] = input_rows
        expected = manifest['expected_matches_by_rule']
        for route in actual:
            selected = {rule: count for rule, count in expected.items()
                        if count and (route == 'all' or (rule in corpus['hot']) == (route == 'hot'))}
            if actual[route] != selected:
                raise AssertionError(f'{route}: independent per-rule count oracle mismatch')
        report['status'] = 'passed'
        report['matches_by_route'] = {route: sum(counts.values()) for route, counts in actual.items()}
        report['diagnostic_total_wall_seconds'] = time.monotonic() - start
    except BaseException as error:
        report['status'] = 'failed'
        report['error'] = repr(error)
        raise
    finally:
        original = sys.exception()
        cleanup_errors = []
        try:
            inspection = subprocess.run(['docker', 'inspect', name], capture_output=True, text=True, timeout=30)
            if inspection.returncode == 0:
                report['container_state'] = json.loads(inspection.stdout)[0]['State']
        except (OSError, subprocess.SubprocessError, ValueError, KeyError) as error:
            cleanup_errors.append(error)
        try:
            cleanup = subprocess.run(['docker', 'rm', '-f', '-v', name], capture_output=True, text=True, timeout=30)
            if cleanup.returncode and 'No such container' not in cleanup.stderr:
                raise subprocess.CalledProcessError(cleanup.returncode, cleanup.args, cleanup.stdout, cleanup.stderr)
        except (OSError, subprocess.SubprocessError) as error:
            cleanup_errors.append(error)
        if cleanup_errors:
            report['cleanup_errors'] = [repr(error) for error in cleanup_errors]
            report['status'] = 'failed'
        (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
        if cleanup_errors:
            raise BaseExceptionGroup('Owned container cleanup failed',
                                     ([original] if original is not None else []) + cleanup_errors)
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--image', default=IMAGE)
    args = parser.parse_args()
    qualify(args.dataset, args.output, args.image)
