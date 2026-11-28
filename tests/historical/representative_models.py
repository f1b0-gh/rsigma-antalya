#!/usr/bin/env python3
"""Qualify finite value/type/identity witnesses, then run a disk-admitted population."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from representative_data import FIXTURE, exact_multiset, oracle
from representative_sql import (
    COUNT_PIPELINE,
    MODELS,
    RAW_RULES,
    RULES,
    SCALE_RULES,
    STATE_RULES,
    queries,
    rules,
)
from scale_models import DEFAULT_IMAGE, execute_owned

GIB = 1024**3
RESERVE = 4 * GIB
PROBE = 1_000_000
MATRIX_FIXTURES = Path(__file__).resolve().parents[1] / 'sigma-execution/fixtures'


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def receipts(path):
    text = path.read_text()
    cursor = 0
    decoder = json.JSONDecoder()
    result = {}

    def next_doc():
        nonlocal cursor
        obj, cursor = decoder.raw_decode(text, cursor)
        while cursor < len(text) and text[cursor].isspace():
            cursor += 1
        return obj

    while cursor < len(text):
        label = next_doc()['data'][0]['receipt']
        check(label not in result, f'duplicate receipt {label}')
        result[label] = next_doc()
    return result


def set_path(target, path, value):
    *prefix, key = path.split('.')
    for part in prefix:
        target = target.setdefault(part, {})
    target[key] = value


def original_event(row, expected):
    body = {
        'event_id': row['event_id'],
        'observed_us': row['observed_us'],
        'process': {'parent': {}},
        'linux': {},
    }
    state = dict(zip(expected['state_order'], row['states'], strict=True))
    for field, (path, _) in expected['native_fields'].items():
        presence = state.get(field, 2)
        if presence:
            set_path(body, path, None if presence == 1 else row[field])
    return body


def validate_native(records, rows, model, expected):
    by_id = {row['event_id']: row for row in rows}
    exact_multiset([r['event_id'] for r in records], by_id)
    for record in records:
        row = by_id[record['event_id']]
        types = {}
        expected_body = {}
        state = dict(zip(expected['state_order'], row['states'], strict=True))
        for name, (path, ty) in expected['native_fields'].items():
            if model == 'hybrid' and name in expected['hybrid_hot']:
                continue
            if state.get(name, 2) != 2 and name != 'codes':
                continue
            types[path] = ty
            set_path(expected_body, path, row[name])
        if model == 'json':
            types['observed_us'] = 'Int64'
            expected_body['observed_us'] = row['observed_us']
        count = len(row['steps'])
        exact_multiset(
            [(record['types'], json.loads(record['body']), record['step_codes'], record['step_args'])],
            [(types, expected_body, ['Int64'] * count, ['Array(Nullable(String))'] * count)],
        )


def qualify_state(inputs, directory, schema, model):
    # Check the same Sigma documents, contract and physical bindings against live DESCRIBE.
    for name in STATE_RULES:
        case = json.loads((inputs / 'cases' / f'data_state_{name}.json').read_text())
        expected_schema = dict(case['schema'], timestamp="DateTime64(6, 'UTC')", id='UInt32')
        check(schema == expected_schema, f'{model}: state view schema differs: {schema}')
        contract = directory / 'state-contract.json'
        columns = directory / f'{model}-state-columns.json'
        rule = directory / f'state-{name}.yml'
        write(contract, case['data_contract'])
        write(columns, schema)
        rule.write_text(case['rule'])
        output = subprocess.check_output(
            [str(inputs / 'rsigma-data'), 'qualify', str(contract), str(rule), str(columns)],
            text=True,
            timeout=30,
        )
        report = json.loads(output)
        check(
            not report['issues'] and len(report['rules']) == 1 and report['rules'][0]['compatible'],
            f'{model}: incompatible state rule {name}',
        )
        write(directory / f'{model}-state-{name}.json', report)


def verify(results, rows, finite, directory, inputs):
    fixture = inputs / 'fixture'
    templates, expected = oracle(fixture)
    names = [r['event_id'] for r in templates]
    matches = expected['matches']
    copies = {name: rows // 7 + int(idx < rows % 7) for idx, name in enumerate(names)}

    def data(label):
        return results[label]['data']

    def check_plan(label):
        plan = results[label + '/plan']['data']
        statistics = results[label]['statistics']
        check(plan and all(r.get('explain') for r in plan), label)
        check(statistics['rows_read'] > 0 and statistics['bytes_read'] > 0, label)

    exact_multiset(
        data('settings'),
        [
            {'name': n, 'value': '0'}
            for n in (
                'input_format_json_try_infer_numbers_from_strings',
                'input_format_try_infer_dates',
                'input_format_try_infer_datetimes',
                'output_format_json_quote_64bit_integers',
            )
        ],
    )

    def check_rule(label, name):
        check_plan(label)
        if finite:
            exact_multiset([r['event_id'] for r in data(label)], matches[name])
        else:
            exact_multiset(data(label), [{'matches': sum(copies[k] for k in matches[name])}])

    for model in MODELS:
        prefix = model + '/'
        inserted = data(prefix + 'inserted')
        check(
            len(inserted) == 1
            and inserted[0]['parts'] > 0
            and inserted[0]['rows'] == rows
            and inserted[0]['max_merge_level'] == 0
            and inserted[0]['merging'] == 0,
            f'{model}: incomplete insert or background merge: {inserted}',
        )
        if finite:
            schema = {r['name']: r['type'] for r in data(prefix + 'schema')}
            types = expected['physical_types']
            names_physical = (
                set(types) - {'data'} if model == 'typed' else set(expected['common_physical']) | {'data'}
            )
            if model == 'hybrid':
                names_physical.update(expected['hybrid_hot'])
            wanted = {n: types[n] for n in names_physical}
            if model != 'typed':
                validate_native(data(prefix + 'native'), templates, model, expected)
            check(
                schema.keys() == wanted.keys()
                and all(''.join(schema[k].split()) == ''.join(v.split()) for k, v in wanted.items()),
                f'{model} schema mismatch: {schema}',
            )
            expected_values = [
                dict(r, score_bits=0xBFF8000000000000 if r['score'] == -1.5 else 0x3FC0000000000000)
                for r in templates
            ]
            records = data(prefix + 'values')
            exact_multiset(records, expected_values)
            original = [json.loads(line) for line in (fixture / 'events.ndjson').read_text().splitlines()]
            exact_multiset([original_event(r, expected) for r in records], original)
            state_schema = {r['name']: r['type'] for r in data(prefix + 'state_schema')}
            qualify_state(inputs, directory, state_schema, model)
            for name in STATE_RULES:
                check_plan(prefix + 'state/' + name)
                exact_multiset(
                    data(prefix + 'state/' + name), [{'id': names.index(k)} for k in matches[name]]
                )
            check_plan(prefix + 'window')
            window = data(prefix + 'window')
            check(len(window) == 1 and window[0]['event_count'] == 5, f'{model}: window group/count')
            exact_multiset(
                [
                    [r['detection'], r['event_id'], r['timestamp']]
                    for r in window[0]['__rsigma_contributions']
                ],
                expected['contributions'],
            )
        else:
            expected_population = [
                dict(
                    r,
                    copies=copies[r['event_id']],
                    unique_cycles=copies[r['event_id']],
                    first=0,
                    last=copies[r['event_id']] - 1,
                    malformed=0,
                )
                for r in templates
            ]
            exact_multiset(data(prefix + 'population'), expected_population)
            if model == 'json':
                exact_multiset(data('json/embedded_clock'), [{'mismatches': 0}])
        for name in (RULES.keys() - {'raw_absent_or_null'}) if finite else SCALE_RULES:
            check_rule(prefix + 'rule/' + name, name)
        check_plan(prefix + 'clock')
        exact_multiset(data(prefix + 'clock'), [{'matches': copies['upper-a'] + copies['upper-b']}])
    for name in RAW_RULES if finite else ('seq_equal',):
        check_rule('raw/' + name, name)
    stored = data('storage')
    exact_multiset([r['model'] for r in stored], MODELS)
    check(
        all(
            r['rows'] == rows
            and r['max_merge_level'] == 0
            and r['parts'] == data(r['model'] + '/inserted')[0]['parts']
            and min(r['parts'], r['compressed_bytes'], r['disk_bytes']) > 0
            for r in stored
        ),
        'Incomplete physical storage',
    )
    return stored


def capacity(probe_rows, disk_bytes, request, budget, free):
    if min(probe_rows, disk_bytes, request) <= 0:
        raise ValueError('positive probe/population required')
    available = max(0, min(budget, free - RESERVE))
    admitted = min(request, available * probe_rows // (2 * disk_bytes))
    estimate = (2 * disk_bytes * admitted + probe_rows - 1) // probe_rows
    return {
        'probe_rows': probe_rows,
        'probe_disk_bytes': disk_bytes,
        'requested': request,
        'admitted': admitted,
        'estimate_bytes': estimate,
        'available_bytes': available,
        'free_bytes': free,
        'budget_bytes': budget,
        'reserve_bytes': RESERVE,
    }


def prelaunch(output, budget, estimate):
    free = shutil.disk_usage(output).free
    if estimate > min(budget, free - RESERVE):
        raise OSError(f'Prelaunch storage refusal: estimate={estimate}, budget={budget}, free={free}')
    return free


def profile(args, root, inputs, paths, matrix, rows, finite, estimate):
    root.mkdir()
    report = {
        'rows': rows,
        'image': args.image,
        'performance_qualified': False,
        'merge_policy': 'SYSTEM STOP MERGES on each representative table before insertion',
        'budget': args.disk_budget,
        'reserve': RESERVE,
        'timeout_seconds': args.timeout,
        'container_memory_bytes': 1536 * 1024**2,
        'cpus': 2,
    }
    try:
        names = [r['event_id'] for r in oracle(inputs / 'fixture')[0]]
        sql = queries(inputs, paths, rows, finite, matrix, names)
        report['prelaunch_free_bytes'] = prelaunch(root, args.disk_budget, estimate)
        execute_owned(
            inputs / 'fixture',
            root,
            sql,
            args.image,
            args.disk_budget,
            args.timeout,
            RESERVE,
            report,
            'stdout.jsons',
        )
        results = receipts(root / 'stdout.jsons')
        report['storage'] = verify(results, rows, finite, root, inputs)
        report['engine'] = results['version']['data'][0]['version']
        write(root / 'results.json', results)
        report['status'] = 'passed'
    except BaseException as error:
        report.update(status='failed', error=repr(error))
        raise
    finally:
        write(root / 'report.json', report)
    return report


def run(args):
    if (
        not 7 <= args.rows <= 50_000_000
        or not GIB <= args.disk_budget <= 16 * GIB
        or not 120 <= args.timeout <= 3600
    ):
        raise ValueError('Require 7..50M rows, 1..16GiB budget and 120..3600s timeout')
    root = args.output.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    sources = {
        'rsigma': args.binary,
        'rsigma-data': args.data_binary,
        'matrix': args.matrix_binary,
        'count.yml': COUNT_PIPELINE,
        **{
            'fixture/' + n: FIXTURE / n
            for n in ('events.ndjson', 'expected.json', 'scoped.yml', 'window.yml', 'file-null.yml')
        },
        **{
            'cases/' + n.name: n
            for n in (MATRIX_FIXTURES / f'data_state_{k}.json' for k in ('exists', 'missing', 'null'))
        },
    }
    with tempfile.TemporaryDirectory(dir=root) as scratch:
        inputs = Path(scratch)
        digests = snapshot(sources, inputs)
        write(root / 'inputs.json', digests)
        campaign(args, root, inputs)


def snapshot(sources, inputs):
    digests = {}
    for role, source in sources.items():
        executable = role in ('rsigma', 'rsigma-data', 'matrix')
        if executable and not os.access(source, os.X_OK):
            raise PermissionError(f'{role} source is not executable: {source}')
        dest = inputs / role
        dest.parent.mkdir(parents=True, exist_ok=True)
        with source.open('rb') as src, dest.open('xb') as dst:
            if shutil.disk_usage(inputs).free < RESERVE + os.fstat(src.fileno()).st_size:
                raise OSError(f'Storage refusal while copying {role}')
            shutil.copyfileobj(src, dst)
        dest.chmod(0o500 if executable else 0o400)
        digests[role] = {'source': str(source.resolve()), 'sha256': sha(dest), 'bytes': dest.stat().st_size}
    return digests


def campaign(args, root, inputs):
    rule_dir = inputs / 'rules'
    rule_dir.mkdir()
    paths = rules(rule_dir)
    shutil.copytree(rule_dir, root / 'rules')
    write(root / 'rule-hashes.json', {n: sha(p) for n, p in paths.items()})
    refusals = {}
    for route, options in [('flat', ['-O', 'array_fields=tags']), ('raw', ['-O', 'json_field=data'])]:
        proc = subprocess.run(
            [
                str(inputs / 'rsigma'),
                'backend',
                'convert',
                '-t',
                'clickhouse',
                *options,
                str(inputs / 'fixture/scoped.yml'),
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        check(
            proc.returncode == 2
            and not proc.stdout.strip()
            and 'does not support array object-scope matching' in proc.stderr,
            f'{route}: scoped rule unexpectedly converted or refused for different reason',
        )
        refusals[route] = proc.stderr.strip()
    write(root / 'expected-refusals.json', refusals)
    # Extend the same matrix contract with an explicit-null-only rule. Its reference
    # events have one explicit null (ID 1); the representative oracle names "lower".
    case = json.loads((inputs / 'cases/data_state_null.json').read_text())
    case.update(
        id='data_state_explicit_null',
        rule=(inputs / 'fixture/file-null.yml').read_text(),
        description='Explicit null file with declared presence',
        expected=[{'id': 1}],
        expected_eval=[{'id': 1}],
    )
    write(inputs / 'cases/data_state_explicit_null.json', case)
    write(root / 'explicit-null-case.json', case)
    matrix = inputs / 'state-matrix'
    subprocess.run(
        [
            str(inputs / 'matrix'),
            '--fixtures',
            str(inputs / 'cases'),
            '--filter',
            'data_state_',
            '--profile',
            'columns',
            '--output',
            str(matrix),
        ],
        check=True,
        timeout=120,
    )
    report = json.loads((matrix / 'report.json').read_text())
    compiled = {
        c['case']
        for c in report['cases']
        if c['profile'] == 'columns' and c['status'] == 'reference_and_conversion_only'
    }
    check(
        report['failures'] == 0 and compiled == {'data_state_' + n for n in STATE_RULES},
        'Incomplete state matrix conversion',
    )
    shutil.copytree(matrix, root / 'state-matrix')
    write(
        root / 'matrix-sql-hashes.json',
        {n: sha(matrix / f'data_state_{n}-columns/query.sql') for n in STATE_RULES},
    )
    profile(args, root / 'finite', inputs, paths, matrix, 7, True, 16 * 1024**2)
    if args.rows == 7:
        return
    count = min(args.rows, PROBE)
    probe = profile(args, root / 'probe', inputs, paths, matrix, count, False, GIB)
    if args.rows == count:
        return
    cost = sum(r['disk_bytes'] for r in probe['storage'])
    admission = capacity(count, cost, args.rows, args.disk_budget, shutil.disk_usage(root).free)
    write(root / 'admission.json', admission)
    if admission['admitted'] > count:
        profile(
            args,
            root / 'amplified',
            inputs,
            paths,
            matrix,
            admission['admitted'],
            False,
            admission['estimate_bytes'],
        )


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--data-binary', type=Path, required=True)
    parser.add_argument('--matrix-binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=50_000_000)
    parser.add_argument('--disk-budget', type=int, default=16 * GIB)
    parser.add_argument('--timeout', type=int, default=1800)
    parser.add_argument('--image', default=DEFAULT_IMAGE)
    run(parser.parse_args())
