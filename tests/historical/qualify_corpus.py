#!/usr/bin/env python3
"""Check every corpus occurrence against the independent synthetic template oracle."""
import argparse
import importlib.util
import json
from pathlib import Path
import subprocess
import time
import sys
import uuid
from corpus import FIELDS, matches, templates, terms

ROOT = Path(__file__).resolve().parents[2]
IMAGE = 'altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf'


def sql_literal(value):
    if value is None:
        return 'NULL'
    return "'" + value.replace('\\', '\\\\').replace("'", "\\'") + "'"


def occurrence_queries(corpus, manifest, files):
    rows = manifest['rows']
    if type(rows) is not int or rows < 303:
        raise ValueError('Corpus qualification requires at least 303 occurrences')
    parsed = {rule: terms(predicate) for rule, predicate in corpus['rules'].items()}
    patterns = templates(parsed)
    oracle = [sorted(rule for rule, predicate in parsed.items() if matches(row, predicate)) for row in patterns]
    if oracle != [sorted(ids) for ids in manifest['oracle']['template_rule_ids']]:
        raise ValueError('Manifest template oracle differs from the independent predicates')
    routes = {'all': set(parsed), 'hot': set(corpus['hot']), 'scheduled': set(parsed) - set(corpus['hot'])}
    selected = {route: [[rule for rule in ids if rule in allowed] for ids in oracle]
                for route, allowed in routes.items()}
    cycles, remainder = divmod(rows, len(patterns))
    expected_occurrences = {route: sum(cycles + int(i < remainder) for i, ids in enumerate(values) if ids)
                            for route, values in selected.items()}
    fields = ', '.join(f'`{field}` Nullable(String)' for field in FIELDS)
    columns = ', '.join(f'expected_{route} Array(String)' for route in routes)
    sql = f'SET output_format_json_quote_64bit_integers=0;\nCREATE TABLE qualification_templates (template_id UInt16, {fields}, {columns}) ENGINE=Memory;\n'
    values = []
    for i, row in enumerate(patterns):
        arrays = ['[' + ','.join(sql_literal(rule) for rule in selected[route][i]) + ']' for route in routes]
        values.append('(' + ','.join([str(i), *(sql_literal(row[field]) for field in FIELDS), *arrays]) + ')')
    sql += 'INSERT INTO qualification_templates VALUES ' + ','.join(values) + ';\n'

    def checks(identity):
        return (f"count() AS occurrences, groupBitmap(q.ordinal) AS distinct_ids, "
                f"countIf({identity} != concat('corpus-', leftPad(toString(q.ordinal),10,'0')) "
                f"OR q.ordinal >= {rows}) AS identity_errors")

    timestamp = "toDateTime64('2026-11-24 12:05:00',6,'UTC')"
    context = f"ifNull(q.tenant != 'tenant-a',1) OR ifNull(q.ts != {timestamp},1)"
    equal_fields = ' AND '.join(
        f"(isNull(q.`{field}`)=isNull(e.`{field}`) AND ifNull(q.`{field}`,'')=ifNull(e.`{field}`,''))"
        for field in FIELDS)
    sql += (f"SELECT 'input' AS route, {checks('q.`event.id`')}, "
            f"countIf({context} OR q.`event.kind` != 'alert' OR ifNull(q.ingest_ts != {timestamp},1)) AS context_errors, "
            f"countIf(NOT ({equal_fields})) AS field_errors "
            "FROM (SELECT *, `@timestamp` AS ts, toUInt64OrZero(substring(`event.id`,8)) AS ordinal FROM detect) q "
            f"LEFT JOIN qualification_templates e ON q.ordinal % {len(patterns)}=e.template_id FORMAT JSONEachRow;\n")
    for route, key in [('all', 'bundle_all.sql'), ('hot', 'bundle_prefiltre.sql'), ('scheduled', 'planifie.sql')]:
        query = '\n'.join(line for line in files[key].splitlines() if not line.startswith('--')).strip().rstrip(';')
        # Exact arrays establish rule attribution. Bitmap cardinality plus the
        # canonical bounded IDs and independent expected count establish coverage.
        sql += (f"SELECT '{route}' AS route, {checks('q.event_id')}, countIf({context}) AS context_errors, "
                f"countIf(arraySort(q.matched) != e.expected_{route}) AS rule_errors, "
                "sumMap(mapFromArrays(q.matched,arrayMap(x -> toUInt64(1),q.matched))) AS rule_counts "
                "FROM (SELECT *, toUInt64OrZero(substring(event_id,8)) AS ordinal "
                f"FROM ({query})) q LEFT JOIN qualification_templates e "
                f"ON q.ordinal % {len(patterns)}=e.template_id FORMAT JSONEachRow;\n")
    return sql, expected_occurrences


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
    queries, expected_occurrences = occurrence_queries(corpus, manifest, files)
    (output / 'queries.sql').write_text(queries)
    name = 'rsigma-corpus-' + uuid.uuid4().hex[:12]
    command = ['docker', 'run', '-i', '--rm', '--name', name, '--network=none', '--cpus=2',
               '--memory=1536m', '--memory-swap=1536m',
               '--mount', f'type=bind,src={dataset.resolve()},dst=/inputs,readonly',
               '--entrypoint=clickhouse', image, 'local',
               '--multiquery', '--max_threads=2', '--max_memory_usage=1073741824',
               '--param_tenant=tenant-a', '--param_wm=2026-11-24 12:00:00', '--param_now=2026-11-24 12:10:00']
    report = {'classification': 'synthetic functional occurrence qualification', 'rows': manifest['rows'],
              'performance_qualified': False, 'container_name': name, 'clocks': 'process includes Docker startup, ingestion and qualification queries',
              'exclusions': ['No SIEM delivery or controller time in this clock.', 'No quiet-host performance admission.']}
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
        observations = {}
        for line in (output / 'results.ndjson').read_text().splitlines():
            row = json.loads(line)
            route = row.pop('route')
            if route in observations:
                raise AssertionError('Duplicate occurrence observation')
            observations[route] = row
        report['occurrence_checks'] = observations
        if set(observations) != {'input', 'all', 'hot', 'scheduled'}:
            raise AssertionError('Incomplete occurrence observations')
        for route, observed in observations.items():
            expected_count = manifest['rows'] if route == 'input' else expected_occurrences[route]
            errors = ['identity_errors', 'context_errors', 'field_errors' if route == 'input' else 'rule_errors']
            if (int(observed['occurrences']) != expected_count or int(observed['distinct_ids']) != expected_count
                    or any(int(observed[key]) for key in errors)):
                raise AssertionError(f'{route}: occurrence coverage or attribution mismatch: {observed}')
        report['observed_input_rows'] = int(observations['input']['occurrences'])
        expected = manifest['expected_matches_by_rule']
        actual = {route: {rule: int(count) for rule, count in observations[route]['rule_counts'].items()}
                  for route in expected_occurrences}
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
