#!/usr/bin/env python3
"""Check every corpus occurrence against the independent synthetic template oracle."""
import argparse
import importlib.util
import json
from pathlib import Path
import time
from corpus import FIELDS, matches, templates, terms
from corpus_batches import input_batches
from scale_models import DEFAULT_IMAGE as IMAGE, execute_owned

ROOT = Path(__file__).resolve().parents[2]
MODES = {'query': None, 'mv-bundle': 'mv_bundle.sql', 'mv-individual': 'mv_individuelles.sql'}
GIB = 1024**3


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


def qualify(dataset, output, image, *, mode='query', timeout_seconds=300, max_disk_bytes=8*GIB,
            insert_block_rows=32768, insert_batch_rows=100000):
    import hashlib
    if mode not in MODES or not 30 <= timeout_seconds <= 3600 or not GIB <= max_disk_bytes <= 16*GIB:
        raise ValueError('Require a declared mode, timeout 30..3600 seconds and disk budget 1..16 GiB')
    if type(insert_block_rows) is not int or not 1000 <= insert_block_rows <= 1000000:
        raise ValueError('Require an insert block limit of 1000..1000000 rows')
    if type(insert_batch_rows) is not int or not 0 <= insert_batch_rows <= 1000000:
        raise ValueError('Require insertion request rows of 0 (single request) or 1..1000000')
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
    revision = exporter.version(corpus)
    installation = ''
    if mode != 'query':
        installation = files[MODES[mode]] + "SET short_circuit_function_evaluation='force_enable';\n"
        files['bundle_prefiltre.sql'] = ("SELECT tenant, event_id, ts, groupArray(rule_id) AS matched "
                                        "FROM alerts GROUP BY tenant, event_id, ts")
    queries, expected_occurrences = occurrence_queries(corpus, manifest, files)
    if mode != 'query':
        queries += ("SELECT 'materialized' AS route, count() AS alerts, "
                    f"countIf(ifNull(rule_version != {sql_literal(revision)},1)) AS version_errors, "
                    "(SELECT count() FROM system.tables WHERE database=currentDatabase() "
                    "AND engine='MaterializedView') AS installed_views FROM alerts FORMAT JSONEachRow;\n")
    report = {'classification': 'synthetic functional occurrence qualification', 'rows': manifest['rows'],
              'mode': mode, 'image_reference': image, 'rule_version': revision,
              'performance_qualified': False,
              'clocks': 'process includes batch preparation, Docker startup, ingestion and qualification queries',
              'limits': {'cpus': 2, 'container_memory_bytes': 1536*1024**2,
                         'query_memory_bytes': GIB, 'insert_block_rows': insert_block_rows,
                         'insertion_request_rows': insert_batch_rows,
                         'use_strict_insert_block_limits': True,
                         'disk_budget_bytes': max_disk_bytes, 'minimum_free_bytes': 4*GIB,
                         'timeout_seconds': timeout_seconds},
              'exclusions': ['No SIEM delivery or controller time in this clock.', 'No quiet-host performance admission.']}
    start = time.monotonic()
    try:
        fields = ['tenant', 'event.id', 'event.kind', '@timestamp', 'ingest_ts', *exporter.FIELDS]
        structure = ', '.join(f'`{field}` ' + ('Nullable(String)' if field in exporter.FIELDS else 'String') for field in fields)
        columns = ', '.join('`' + field + '`' for field in fields)
        # INSERT SELECT otherwise treats the row target as a squashing minimum.
        # Bound transient predicate arrays in the MV without relaxing memory limits.
        with input_batches(dataset, output / 'input-batches', manifest, insert_batch_rows,
                           max_disk_bytes, 4*GIB, report,
                           deadline=start + timeout_seconds) as (inputs, parts, copied_bytes):
            ingestion = (f"SET use_strict_insert_block_limits=1, max_insert_block_size={insert_block_rows}, "
                         f"min_insert_block_size_rows={insert_block_rows}, min_insert_block_size_bytes=0;\n")
            ingestion += ''.join(f"INSERT INTO detect_ins ({columns}) SELECT {columns} FROM "
                                 f"file('/inputs/{part}', 'JSONEachRow', '{structure}');\n" for part in parts)
            (output / 'ingestion.sql').write_text(ingestion)
            remaining = timeout_seconds - (time.monotonic() - start)
            if remaining <= 0:
                raise TimeoutError('Corpus preparation exhausted the qualification deadline')
            execute_owned(inputs, output, files['schema.sql'] + installation + ingestion + queries,
                          image, max_disk_bytes - copied_bytes, remaining, 4*GIB, report, stdout_name='results.ndjson',
                          query_parameters={'tenant': 'tenant-a', 'wm': '2026-11-24 12:00:00', 'now': '2026-11-24 12:10:00'})
        observations = {}
        for line in (output / 'results.ndjson').read_text().splitlines():
            row = json.loads(line)
            route = row.pop('route')
            if route in observations:
                raise AssertionError('Duplicate occurrence observation')
            observations[route] = row
        if mode != 'query':
            metadata = observations.pop('materialized')
            report['materialized_view_checks'] = metadata
            expected_views = 1 if mode == 'mv-bundle' else len(corpus['hot'])
            expected_alerts = sum(manifest['expected_matches_by_rule'][rule] for rule in corpus['hot'])
            if metadata != {'alerts': expected_alerts, 'version_errors': 0, 'installed_views': expected_views}:
                raise AssertionError(f'Materialized view installation or alert version mismatch: {metadata}')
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
        report['observed_peak_owned_bytes'] = (report.get('copied_input_bytes', 0)
                                               + report.get('observed_peak_storage_bytes', 0))
        (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--image', default=IMAGE)
    parser.add_argument('--mode', choices=MODES, default='query')
    parser.add_argument('--timeout-seconds', type=int, default=300)
    parser.add_argument('--max-disk-bytes', type=int, default=8*GIB)
    parser.add_argument('--insert-block-rows', type=int, default=32768)
    parser.add_argument('--insert-batch-rows', type=int, default=100000,
                        help='rows per insertion request; 0 keeps one request for the entire source')
    args = parser.parse_args()
    qualify(args.dataset, args.output, args.image, mode=args.mode,
            timeout_seconds=args.timeout_seconds, max_disk_bytes=args.max_disk_bytes,
            insert_block_rows=args.insert_block_rows, insert_batch_rows=args.insert_batch_rows)
