#!/usr/bin/env python3
"""Measure actual snapshot-bound runner queries with complete output admission."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
import common
from harness import EngineError, Query, equivalent, measure, failure_details, classify
from iceberg import Iceberg
from iceberg_runner import (IcebergServices, RunnerClient, BASE_MICROS, DETECTION, CORRELATION,
                            DETECTION_ID, CORRELATION_ID, admit, prepared_query, identity_refusal, require_counters)
from source_evidence import snapshot as snapshot_sources
from conversion import error_record


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n')


def export(binary, fixture, output):
    env = dict(os.environ, RSIGMA_ICEBERG_QUERY_FIXTURE=str(fixture.resolve()),
               RSIGMA_ICEBERG_QUERY_OUTPUT=str(output.resolve()))
    subprocess.run([str(binary.resolve()), '--ignored', '--exact', 'export_snapshot_queries'],
                   env=env, check=True, capture_output=True, text=True, timeout=120)
    return {case['name']: case['queries'] for case in json.loads(output.read_text())}


def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    snapshot_sources(args.output)
    report = {'complete': False, 'sessions': [], 'rows': args.rows,
              'profile': 'Pinned unpartitioned Iceberg snapshots; one local Antalya server and local RustFS/REST catalog; no swarm',
              'output': 'Full original detection rows or full correlation output including contributions; query HTTP and decoding, not end-to-end runner throughput',
              'exporters': {name: {'path': str(binary.resolve()), 'sha256': hashlib.sha256(binary.read_bytes()).hexdigest()}
                            for name, binary in [('baseline', args.baseline), ('current', args.current)]}}
    try:
        for session in range(args.sessions):
            out = args.output / str(session)
            out.mkdir()
            record = {'cases': {}}
            report['sessions'].append(record)
            with IcebergServices(out) as services:
                client = RunnerClient(services)
                with Iceberg(services, client, out) as ice:
                    paths = []
                    started = time.perf_counter_ns()
                    for i in range(4):
                        start, end = args.rows * i // 4, args.rows * (i+1) // 4
                        path = f'warehouse/staging/events-{i}.parquet'
                        paths.append('s3://' + path)
                        client.raw(f"INSERT INTO FUNCTION s3('http://rustfs:9000/{path}','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT toString(number) AS id,fromUnixTimestamp64Micro(toInt64(number)*1000+{BASE_MICROS}) AS ts,'a' AS tenant,if(number%64=0,'match','other') AS E,hex(MD5(toString(number))) AS wide FROM numbers({start},{end-start}) SETTINGS output_format_parquet_row_group_size=8192")
                    ice.import_files(paths, 'events')
                    catalog = ice.observe('namespaces/logs/tables/events')
                    snapshot = catalog['metadata']['current-snapshot-id']
                    table = 'exp_ice.`logs.events`'
                    settings = {'iceberg_snapshot_id': str(snapshot)}
                    columns = [row[:2] for row in client.rows('DESCRIBE TABLE ' + table, settings)[0]]
                    record.update(catalog=catalog, columns=columns, preparation_ns=time.perf_counter_ns()-started)
                    client.raw(f'CREATE TABLE exp_hot ENGINE=MergeTree ORDER BY id AS SELECT * FROM {table} WHERE modulo(toUInt64(id),2)=0', settings)
                    hot_uuid = client.rows("SELECT toString(uuid) FROM system.tables WHERE database='default' AND name='exp_hot'")[0][0][0]
                    cases = []
                    oracles = {}
                    for name, lower, upper in [('selective', 0, 512), ('after-data', args.rows, args.rows+512),
                                                ('broad', 0, min(args.rows, 65536))]:
                        for kind, yaml in [('detection', DETECTION), ('correlation', CORRELATION)]:
                            # A separate mixed-source case verifies identical overlap and evidence.
                            for mixed in (False, True) if name == 'selective' else (False,):
                                key = name + '-' + kind + ('-mixed' if mixed else '')
                                from_us, to_us = BASE_MICROS + lower*1000, BASE_MICROS + upper*1000
                                history = 1_000_000 if kind == 'correlation' else 0
                                case = {'name': key, 'yaml': yaml, 'from': from_us, 'to': to_us, 'history': history}
                                if mixed:
                                    case['hot'] = {'table': 'exp_hot', 'table_uuid': hot_uuid}
                                cases.append(case)
                                begin = max(0, lower if kind == 'detection' else upper-1000)
                                ids = [i for i in range(begin, min(args.rows, upper)) if i % 64 == 0]
                                oracles[key] = kind, ids
                    fixture = {'database': 'exp_ice', 'table': 'logs.events', 'table_uuid': catalog['metadata']['table-uuid'],
                               'snapshot_id': snapshot, 'columns': columns, 'cases': cases}
                    save(out / 'fixture.json', fixture)
                    exports = {name: export(binary, out/'fixture.json', out/(name+'-queries.json'))
                               for name, binary in [('baseline', args.baseline), ('current', args.current)]}
                    # Append after pinning: every measured query must retain the old snapshot.
                    appended = 'warehouse/staging/appended.parquet'
                    client.raw(f"INSERT INTO FUNCTION s3('http://rustfs:9000/{appended}','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT id,ts,tenant,'hidden-snapshot-conflict' AS E,wide FROM {table} WHERE id='0'", settings)
                    ice.import_files(['s3://' + appended], 'events')
                    latest = ice.observe('namespaces/logs/tables/events')['metadata']['current-snapshot-id']
                    if latest == snapshot:
                        raise ValueError('Snapshot append did not create a new version')
                    record['snapshot_append'] = {'pinned': snapshot, 'latest': latest}
                    for case in cases:
                        key = case['name']
                        kind, ids = oracles[key]
                        target = DETECTION_ID if kind == 'detection' else CORRELATION_ID
                        variants = {}
                        for name, exported in exports.items():
                            matches = [q for q in exported[key] if q['rule_id'] == target]
                            if len(matches) != 1:
                                raise ValueError('Expected exactly one prepared root query')
                            variants[name] = prepared_query(matches[0], snapshot)

                        def execute(query):
                            began = time.perf_counter_ns()
                            text, query_id = client.raw(query.sql+' FORMAT JSON', query.settings)
                            response = json.loads(text)
                            elapsed = time.perf_counter_ns()-began
                            rows = sorted(response['data'], key=lambda row: json.dumps(row, sort_keys=True))
                            timing = {'wall_ns': elapsed,
                                      'engine': dict(response.get('statistics', {}), query_id=query_id),
                                      'response_bytes': len(text.encode())}
                            admit(rows, kind, ids)
                            return rows, timing

                        oracle, _ = execute(variants['baseline'])
                        record['cases'][key] = {'measurement': measure(execute, variants, oracle, warmups=2, repeats=args.samples),
                                                'plans': {name: client.plans(query) for name, query in variants.items()}}
                        if key == 'selective-detection':
                            # A diagnostic fallback, not an engine-default baseline.
                            disabled = dict(variants['current'].settings)
                            for option in ('use_iceberg_partition_pruning', 'allow_experimental_iceberg_read_optimization',
                                           'input_format_parquet_filter_push_down', 'input_format_parquet_page_filter_push_down',
                                           'input_format_parquet_bloom_filter_push_down'):
                                disabled[option] = '0'
                            control = Query(variants['current'].sql, disabled)
                            actual, timing = execute(control)
                            equivalent(actual, oracle)
                            record['pruning_disabled_control'] = {'sql': control.sql, 'settings': disabled, 'timing': timing}
                        save(args.output/'report.json', report)
                        print(session, key, {name: round(value['median_ns']/1e6, 2) for name, value in record['cases'][key]['measurement']['summaries'].items()}, flush=True)
                    # Deliberately corrupt the owned hot copy after timing. A rule predicate
                    # must not hide a conflicting duplicate with a nonmatching payload.
                    client.raw(f"INSERT INTO exp_hot SELECT id,ts,tenant,'hidden-conflict' AS E,wide FROM {table} WHERE id='0'", settings)
                    record['expected_refusals'] = []
                    for route, exported_cases in exports.items():
                        for kind, target in [('detection', DETECTION_ID), ('correlation', CORRELATION_ID)]:
                            exported = next(q for q in exported_cases['selective-'+kind+'-mixed'] if q['rule_id'] == target)
                            query = prepared_query(exported, snapshot)
                            try:
                                client.raw(query.sql + ' FORMAT JSON', query.settings)
                            except EngineError as error:
                                # Match the server diagnostic, not an echoed query string.
                                if not identity_refusal(error):
                                    raise
                                record['expected_refusals'].append({'route': route, 'kind': kind, 'causes': error_record(error)})
                            else:
                                raise ValueError('Conflicting duplicate was silently accepted')
                    record['counters'] = client.counters()
                    measured_ids = [sample['engine']['query_id']
                                    for case in record['cases'].values()
                                    for samples in case['measurement']['samples'].values()
                                    for sample in samples]
                    measured_ids.append(record['pruning_disabled_control']['timing']['engine']['query_id'])
                    require_counters(record['counters'], measured_ids)
                    record['settings'] = client.rows("SELECT name,value FROM system.settings WHERE name LIKE '%iceberg%' OR name LIKE '%parquet%push_down%' ORDER BY name")[0]
                    save(args.output/'report.json', report)
        report['complete'] = True
    except BaseException as error:
        report['failure'] = {'status': classify(error), 'causes': error_record(error), 'details': failure_details(error)}
        raise
    finally:
        save(args.output/'report.json', report)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--baseline', type=Path, required=True, help='Prior iceberg_queries test executable')
    parser.add_argument('--current', type=Path, required=True, help='Current iceberg_queries test executable')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rows', type=int, choices=(65536, 262144, 1048576), default=1048576)
    parser.add_argument('--sessions', type=int, choices=(1, 2), default=2)
    parser.add_argument('--samples', type=int, choices=range(3, 10), default=5)
    run(parser.parse_args())
