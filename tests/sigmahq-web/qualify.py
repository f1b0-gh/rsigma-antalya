#!/usr/bin/env python3
"""Execute the pinned real Webserver rule selection against finite request evidence."""
import argparse
import json
import os
import shutil
import subprocess
import tempfile
import uuid
from collections import Counter
from pathlib import Path

import corpus

HERE = corpus.HERE
IMAGE = 'altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf'
TABLE = 'CREATE TABLE events (occurrence String, original String, payload String) ENGINE=Memory;\n'
RESERVE = 4 * 1024**3
CONTRACT = HERE / 'contract.json'


def save(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + '\n')


def call(argv, stdin=None, expected=0, timeout=90):
    env = {k: v for k, v in os.environ.items() if not k.startswith('RSIGMA_')}
    proc = subprocess.run(argv, input=stdin, capture_output=True, text=True, env=env,
                          timeout=timeout, check=False)
    if proc.returncode != expected:
        raise ValueError(f'{argv[:5]} exited {proc.returncode}, expected {expected}: '
                         f'{proc.stderr[-3000:]} {proc.stdout[-1000:]}')
    return proc.stdout


def lines(text):
    return [json.loads(line) for line in text.splitlines() if line]


def clickhouse(sql, scratch):
    if shutil.disk_usage(scratch).free < RESERVE:
        raise ValueError('less than 4 GiB free space')
    name = f'rsigma-web-{uuid.uuid4().hex}'
    argv = ['docker', 'run', '--pull=never', '--rm', '-i', '--network=none',
            '--cpus=2', '--memory=1g', '--name', name, '--entrypoint', 'clickhouse',
            IMAGE, 'local', '--max_threads=1', '--max_memory_usage=700000000',
            '--max_query_size=2097152', '--max_ast_elements=250000']
    try:
        return lines(call(argv, sql, timeout=120))
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        subprocess.run(['docker', 'rm', '-f', name], capture_output=True, timeout=10,
                       check=False)
        raise


def validate(cli, paths, output):
    prefix = [cli, '--output-format', 'json', 'rule', 'validate', '--fail-level', 'warning']
    checks = {}
    for label, count in [('reference', 85), ('supplemental', 1), ('selected', 86)]:
        check = json.loads(call([*prefix, paths[label]]))
        want = {'total': count, 'detection_rules': count, 'compile_ok': count, 'parse_errors': 0,
                'compile_errors': 0, 'parse_warnings': 0}
        if any(check['summary'][key] != value for key, value in want.items()):
            raise ValueError(f'incomplete validation of {label} rules: {check}')
        checks[label] = check
    refusal = json.loads(call([*prefix, paths['upstream_unsupported']], expected=2))
    save(output / 'validation.json', checks | {'upstream_unsupported': refusal})
    if (refusal['summary']['compile_ok'] != 0 or len(refusal['parse_errors']) != 1
            or 'selection | count() by clientip > 10' not in refusal['parse_errors'][0]):
        raise ValueError('expected the upstream legacy aggregation parser refusal')


def project(data, contract, events, records):
    physical = lines(call([data, 'native', contract, events]))
    rows = []
    for payload, (occurrence, (wire, row)) in zip(physical, records.items(), strict=True):
        logical = json.loads(payload['payload'])
        if corpus.logical_digest(logical) != row['logical_sha256']:
            raise ValueError(f'projected logical payload differs for {occurrence}')
        rows.append({'occurrence': occurrence, 'original': wire, 'payload': payload['payload']})
    return rows


def tuple_for(occurrence, rule, original, payload):
    return (occurrence, rule, corpus.digest(original.encode()), corpus.logical_digest(payload))


def check_native(cli, selected, rows, config, output, expected):
    # One invocation per occurrence binds even byte-identical inputs to their own receipt.
    # Only the canonical logical document enters the native fieldless keyword domain.
    found = []
    for row in rows:
        result = call([cli, '--output-format', 'ndjson', 'engine', 'eval', '--config', config,
                       '--input-format', 'json', '--rules', selected, '--include-event'],
                      row['payload'] + '\n')
        for match in lines(result):
            found.append(tuple_for(row['occurrence'], match['rule_id'], row['original'],
                                   match['event']))
    save(output / 'native-findings.json', sorted(found))
    corpus.compare(expected, found)
    return Counter(row[1] for row in found)


def schema_and_gate(data, contract, rules, selected, scratch, output):
    schema = clickhouse(TABLE + 'SELECT version() AS version FORMAT JSONEachRow;\n'
                        'DESCRIBE TABLE events FORMAT JSONEachRow;', scratch)
    version = schema.pop(0)['version']
    columns = {col['name']: col['type'] for col in schema}
    if columns != {'occurrence': 'String', 'original': 'String', 'payload': 'String'}:
        raise ValueError(f'unexpected live columns {columns}')
    columns_file = scratch / 'columns.json'
    save(columns_file, columns)
    prefix = [data, 'qualify', contract, selected, columns_file]
    admitted = json.loads(call(prefix))
    wanted = Counter(r['id'] for r in rules)
    if (admitted['issues'] or Counter(r['rule'] for r in admitted['rules']) != wanted
            or any(not r['compatible'] or r['issues'] for r in admitted['rules'])):
        raise ValueError(f'incomplete data qualification: {admitted}')
    # Replacing the declared String by native JSON denies the entire collection.
    save(columns_file, columns | {'payload': 'JSON'})
    refused = json.loads(call(prefix, expected=2))
    if (refused['issues'] != [{'code': 'payload_column_type_mismatch', 'field': None}]
            or Counter(r['rule'] for r in refused['rules']) != wanted):
        raise ValueError(f'unexpected incompatible-profile refusal: {refused}')
    save(output / 'data-qualification.json', {'admitted': admitted, 'refused': refused,
                                              'engine_version': version, 'columns': columns})
    return version, admitted['contract_id']


def convert(cli, selected, output, ids):
    result = json.loads(call([cli, '--output-format', 'json', 'backend', 'convert',
                              '--target', 'clickhouse', '--without-pipeline',
                              '-O', 'table=events', '-O', 'json_string_field=payload', selected]))
    if Counter(q['rule_id'] for q in result['queries']) != Counter(ids):
        raise ValueError('converted query inventory differs')
    directory = output / 'sql'
    directory.mkdir()
    queries = {}
    for entry in result['queries']:
        key, query = entry['rule_id'], entry['query']
        (directory / (key + '.sql')).write_text(query + '\n')
        queries[key] = query
    return queries


def check_sql(queries, rows, scratch, output, expected):
    setup = TABLE + 'INSERT INTO events FORMAT JSONEachRow\n'
    setup += '\n'.join(json.dumps(r, ensure_ascii=False) for r in rows) + '\n\n'
    found = []
    ids = list(queries)
    for offset in range(0, len(ids), 8):
        batch = ids[offset:offset + 8]
        # Pair each verbatim generated query, including its required settings, with an
        # independent result-set marker. The table exposes occurrence and original bytes.
        sql = setup + ''.join(f"SELECT '{key}' AS rule_marker FORMAT JSONEachRow;\n"
                              + queries[key] + ' FORMAT JSONEachRow;\n' for key in batch)
        current = None
        seen = []
        for row in clickhouse(sql, scratch):
            if 'rule_marker' in row:
                current = row['rule_marker']
                seen.append(current)
            elif current is None:
                raise ValueError('engine returned an unlabeled row')
            else:
                found.append(tuple_for(row['occurrence'], current, row['original'],
                                       json.loads(row['payload'])))
        if seen != batch:
            raise ValueError('incomplete or reordered SQL result sets')
    save(output / 'sql-findings.json', sorted(found))
    corpus.compare(expected, found)
    return Counter(row[1] for row in found)


def snapshot_inputs(sources, directory):
    snapshots = {}
    for role, source in sources.items():
        executable = role in ('rsigma', 'rsigma-data')
        if executable and not os.access(source, os.X_OK):
            raise PermissionError(f'{role} is not executable: {source}')
        snapshot = directory / role
        with source.open('rb') as original, snapshot.open('xb') as destination:
            size = os.fstat(original.fileno()).st_size
            if shutil.disk_usage(directory).free < RESERVE + size:
                raise ValueError(f'insufficient space to snapshot {role} and retain 4 GiB')
            shutil.copyfileobj(original, destination)
        snapshot.chmod(0o500 if executable else 0o400)
        snapshots[role] = snapshot
    return snapshots


def run(args):
    output = args.output.resolve()
    output.mkdir(mode=0o700, exist_ok=False, parents=True)
    sources = {'rsigma': args.rsigma, 'rsigma-data': args.data, 'sigmahq-archive': args.archive,
               'manifest.json': HERE / 'manifest.json', 'contract.json': CONTRACT,
               'events.jsonl': HERE / 'events.jsonl', 'oracle.jsonl': HERE / 'oracle.jsonl'}
    with tempfile.TemporaryDirectory(dir=output) as temp:
        scratch = Path(temp)
        inputs = snapshot_inputs(sources, scratch)
        digests = {role: corpus.file_digest(path) for role, path in inputs.items()}
        cli, data = inputs['rsigma'], inputs['rsigma-data']
        contract = inputs['contract.json']
        inventory = corpus.read_json(inputs['manifest.json'])
        rules = inventory['rules'][:-1]
        paths = corpus.stage(inputs['sigmahq-archive'], inventory, scratch)
        selected = paths['selected']
        config = scratch / 'config.yml'
        config.write_text('{}\n')
        validate(cli, paths, output)
        records = corpus.requests(inputs['events.jsonl'], inputs['oracle.jsonl'], inventory['rules'])
        expected = [(occurrence, key, ref['input_sha256'], ref['logical_sha256'])
                    for occurrence, (_, ref) in records.items() for key in ref['expected']]
        rows = project(data, contract, inputs['events.jsonl'], records)
        native = check_native(cli, selected, rows, config, output, expected)
        version, contract_id = schema_and_gate(data, contract, rules, selected, scratch, output)
        queries = convert(cli, selected, output, [r['id'] for r in rules])
        sql = check_sql(queries, rows, scratch, output, expected)
    per_rule = []
    for entry in rules:
        key = entry['id']
        per_rule.append({'id': key, 'selection': entry['selection'], 'validation': 'compiled',
                         'native_findings': native[key], 'json_text_findings': sql[key],
                         'mismatched_json_column': 'collection_refused:payload_column_type_mismatch',
                         'sql_file_sha256': corpus.file_digest(output / 'sql' / (key + '.sql'))})
    per_rule.append({'id': inventory['rules'][-1]['id'], 'selection': 'upstream_unsupported',
                     'validation': 'parse_refused:legacy_count_by', 'native': 'not_admitted',
                     'json_text': 'not_admitted', 'mismatched_json_column': 'not_admitted'})
    save(output / 'report.json', {'commit': corpus.COMMIT, 'archive_sha256': digests['sigmahq-archive'],
                                 'inputs_sha256': digests,
                                 'input_paths': {role: str(path.absolute()) for role, path in sources.items()},
                                 'image': IMAGE, 'engine_version': version, 'contract_id': contract_id,
                                 'occurrences': len(records), 'findings_per_admitted_profile': len(expected),
                                 'zero_finding_occurrences': sum(not r['expected'] for _, r in records.values()),
                                 'rules': per_rule})
    print(f'{len(rules)} rules, {len(records)} occurrences, {len(expected)} findings on each admitted profile')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rsigma', type=Path, required=True)
    parser.add_argument('--data', type=Path, required=True, help='pinned rsigma-data executable')
    parser.add_argument('--archive', type=Path, required=True, help='exact GitHub SigmaHQ tar.gz')
    parser.add_argument('--output', type=Path, required=True, help='new evidence directory')
    run(parser.parse_args())
