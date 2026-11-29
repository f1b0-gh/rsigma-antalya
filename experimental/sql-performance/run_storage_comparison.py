#!/usr/bin/env python3
"""Matched hot MergeTree / Iceberg / pySigma Elasticsearch query comparison."""
import argparse
import datetime
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import statistics
import time
import common
from cases import event, expected
from conversion import convert, error_record
from execution import execute, admit, SemanticMismatch
from harness import Client, EngineError, failure_details
from iceberg import Iceberg
from iceberg_tuning import LAYOUTS, fixture_ids, reader_settings
from iceberg_layout import bind_fixture
from iceberg_access import upload, inspect_manifest
from run_iceberg_runner import save
from source_evidence import snapshot as snapshot_sources
from storage import MAPPING
from storage_comparison import (ComparisonServices, WORKLOADS, CASES_BY_NAME, compile_rsigma,
                                reference_contract, write_fixture, verify_manifest, verify_counters)


def snapshot_dependencies(output):
    paths = list((common.ROOT/'tests/performance').glob('*.py'))
    paths += list((common.ROOT/'tests/performance').glob('*.toml'))
    paths += list((common.ROOT/'tests/performance').glob('*.lock'))
    paths += list((common.ROOT/'tests/performance/src').glob('*.rs'))
    paths += [common.ROOT/'tests/performance/requirements.txt', common.ROOT/'tests/performance/detection-count.yml']
    paths += [common.ROOT/'rsigma-antalya-runner/scripts/iceberg_fixture.py',
              common.ROOT/'rust-toolchain.toml']
    paths += list((common.ROOT/'patches').rglob('*.patch'))
    paths += list(common.ROOT.glob('*lock*'))
    hashes = {}
    for path in paths:
        if not path.is_file():
            continue
        relative = path.relative_to(common.ROOT)
        target = output/'dependencies'/relative
        target.parent.mkdir(parents=True, exist_ok=True)
        data = path.read_bytes()
        target.write_bytes(data)
        hashes[str(relative)] = hashlib.sha256(data).hexdigest()
    return hashes


def host_state():
    return {'loadavg': os.getloadavg(), 'cpu_pressure': Path('/proc/pressure/cpu').read_text(),
            'memory_pressure': Path('/proc/pressure/memory').read_text()}


def normalize_rows(rows):
    result = []
    for row in rows:
        row = dict(row)
        stamp = datetime.datetime.fromisoformat(row['@timestamp'].replace('Z', '+00:00'))
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=datetime.timezone.utc)
        delta = stamp-datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
        row['@timestamp'] = (delta.days*86400+delta.seconds)*1_000_000+delta.microseconds
        result.append(row)
    return sorted(result, key=lambda row: row['id'])


def elastic_batches(size):
    # Keep Lucene doc IDs and bulk boundaries independent of the Parquet layout.
    for start in range(0, size, 2000):
        yield [event(i) for i in range(start, min(start+2000, size))]


def prepare(services, ice, client, out, size, layout=LAYOUTS['baseline']):
    started = time.perf_counter_ns()
    services.query_settings = {}
    services.es_request('DELETE', '/rsigma-bench?ignore_unavailable=true')
    services.es_request('PUT', '/rsigma-bench', MAPPING)
    paths, files = [], {}
    table = 'matched_'+str(size)
    for part in range(min(size, layout.files)):
        ids = fixture_ids(size, part, layout)
        path = out/f'{table}-{part}.parquet'
        target = f's3://warehouse/staging/{table}-{part}.parquet'
        files[target] = write_fixture(path, ids, layout)
        upload(ice, path, target)
        path.unlink()
        paths.append(target)
        digest = hashlib.sha256()
        for i in ids:
            digest.update((json.dumps(event(i), sort_keys=True, separators=(',', ':'))+'\n').encode())
        if digest.hexdigest() != files[target]['logical_sha256']:
            raise ValueError('Parquet logical input differs from canonical events')
    elastic_digest = hashlib.sha256()
    for rows in elastic_batches(size):
        lines = [json.dumps(row, sort_keys=True, separators=(',', ':'))+'\n' for row in rows]
        for line in lines:
            elastic_digest.update(line.encode())
        bulk = ''.join(json.dumps({'index': {'_id': str(row['id'])}})+'\n'+line for row, line in zip(rows, lines)).encode()
        response = services.es_request('POST', '/rsigma-bench/_bulk', raw=bulk)
        if response.get('errors') or len(response.get('items', [])) != len(rows):
            raise ValueError('Elasticsearch bulk response incomplete')
    ice.import_files(paths, table)
    document = ice.observe('namespaces/logs/tables/'+table)
    meta = document['metadata']
    snapshot = meta['current-snapshot-id']
    settings = {'iceberg_snapshot_id': str(snapshot)}
    entries = inspect_manifest(client, meta)
    schema = next(s for s in meta['schemas'] if s['schema-id'] == meta['current-schema-id'])
    metrics = verify_manifest(schema, entries, files)
    relation = 'exp_ice.`logs.'+table+'`'
    client.raw('DROP TABLE IF EXISTS events SYNC')
    client.raw('CREATE TABLE events ENGINE=MergeTree ORDER BY id AS SELECT * FROM '+relation, settings)
    client.raw('OPTIMIZE TABLE events FINAL')
    bind_fixture(client, document, 'cold_pinned', 'comparison_ice')
    columns = {}
    for label, name, options in [('hot', 'events', {}), ('catalogue', relation, settings), ('pin', 'cold_pinned', settings)]:
        columns[label] = [r[:2] for r in client.rows('DESCRIBE TABLE '+name, options)[0]]
        values = client.rows('SELECT count(),uniqExact(id),min(id),max(id) FROM '+name, options)[0]
        admit(values, [[size, size, 0, size-1]])
    admit(columns['hot'], columns['catalogue'])
    admit(columns['pin'], columns['catalogue'])
    required = {'E': 'String', 'E_case': 'String', 'User': 'String', 'Value': 'Int64', 'Optional': 'Nullable(String)'}
    if any(dict(columns['hot']).get(name) != kind for name, kind in required.items()):
        raise ValueError('Observed scalar schema differs from conversion contract')
    services.es_request('POST', '/rsigma-bench/_refresh')
    merged = services.es_request('POST', '/rsigma-bench/_forcemerge?max_num_segments=1')
    if merged['_shards']['failed']:
        raise ValueError('Elasticsearch force merge failed')
    services.es_request('POST', '/rsigma-bench/_refresh')
    admit(services.es_request('GET', '/rsigma-bench/_count')['count'], size)
    if size == 8:
        oracle = normalize_rows([event(i) for i in range(8)])
        for name, options in [('events', {}), (relation, settings), ('cold_pinned', settings)]:
            raw, _ = client.raw('SELECT * FROM '+name+' ORDER BY id FORMAT JSON', options)
            admit(normalize_rows(json.loads(raw)['data']), oracle)
        response = services.es_request('POST', '/rsigma-bench/_search?request_cache=false',
                                      {'size': 100, 'sort': [{'id': 'asc'}], 'track_total_hits': True})
        if response.get('timed_out') or response['_shards']['failed']:
            raise ValueError('Incomplete identity control')
        admit(normalize_rows([hit['_source'] for hit in response['hits']['hits']]), oracle)
    return {'rows': size, 'layout': layout.record(), 'elastic_input_sha256': elastic_digest.hexdigest(),
            'elastic_batch_size': 2000, 'elastic_order': 'id', 'files': files, 'manifest_metrics': metrics, 'document': document,
            'snapshot': snapshot, 'table': table, 'schema': columns, 'preparation_ns': time.perf_counter_ns()-started,
            'hot_parts': client.rows("SELECT name,rows,marks,data_compressed_bytes,data_uncompressed_bytes FROM system.parts WHERE active AND database='default' AND table='events' ORDER BY name")[0],
            'elastic_storage': services.es_request('GET', '/rsigma-bench/_stats/store,docs,segments')}


def route_queries(binary, workload, source, *, direct_count=True):
    case_name, mode = WORKLOADS[workload]
    case = CASES_BY_NAME[case_name]
    routes = {}
    for name, database, table in [('hot', 'default', 'events'), ('catalogue', 'exp_ice', 'logs.'+source['table']), ('pin', 'default', 'cold_pinned')]:
        routes[name] = {'engine': 'rsigma_ch', 'tier': name,
                       'compiled': compile_rsigma(binary, case, database, table, mode)}
        if direct_count and case.kind == 'detection':
            routes[name]['count_query'] = compile_rsigma(binary, case, database, table, mode, direct_count=True)
    refusals = {}
    for route in ('pysigma_ch', 'pysigma_esql', 'pysigma_lucene'):
        if not reference_contract(workload, route):
            refusals[route] = {'status': 'unsupported_contract', 'reason':
                'ES|QL COUNT_DISTINCT is approximate' if route == 'pysigma_esql' else 'Lucene route does not emit complete bucketed correlations'}
            continue
        try:
            compiled = convert(case, route, binary, 0, 1)
        except Exception as error:
            refusals[route] = {'status': 'conversion_error', 'causes': error_record(error)}
        else:
            routes[route] = {'engine': route, 'tier': 'hot' if route == 'pysigma_ch' else 'elastic', 'compiled': compiled}
    return case, routes, refusals


def timed(services, case, route, source, identities=False):
    snapshot = source['snapshot'] if route['tier'] in ('catalogue', 'pin') else None
    services.query_settings = {} if snapshot is None else dict(
        reader_settings(getattr(services, 'iceberg_reader_settings', {})), iceberg_snapshot_id=str(snapshot))
    compiled = route['compiled'] if identities else route.get('count_query', route['compiled'])
    actual, sample = execute(services, case, route['engine'], compiled, identities)
    sample.update(tier=route['tier'], snapshot=snapshot)
    if route['tier'] != 'elastic':
        sample['query_id'] = services.last_query_id
    return actual, sample


def admit_routes(services, case, workload, routes, source, oracle, refusals):
    routes = dict(routes)
    for name, route in list(routes.items()):
        try:
            if case.kind == 'detection':
                actual, _ = timed(services, case, route, source, True)
                admit(actual, list(case.ids))
            actual, _ = timed(services, case, route, source)
            admit(actual, oracle)
        except (SemanticMismatch, KeyError, EngineError) as error:
            if name != 'pysigma_ch':
                raise
            refusals[name] = {'status': 'execution_error' if isinstance(error, EngineError) else 'output_contract_failure',
                              'causes': error_record(error)}
            del routes[name]
    required = {'hot', 'catalogue', 'pin'}
    if workload != 'distinct_exact':
        required.add('pysigma_esql')
    if workload == 'contains':
        required.add('pysigma_lucene')
    if not required <= routes.keys():
        raise ValueError('Required comparison route failed admission')
    return routes


def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    source_hashes = snapshot_sources(args.output)
    report = {'complete': False, 'rows': args.rows, 'source_hashes': source_hashes,
              'dependency_hashes': snapshot_dependencies(args.output),
              'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(),
              'direct_count': args.direct_count,
              'layout': LAYOUTS[args.layout].record(), 'iceberg_reader_settings': reader_settings(dict(item.split('=', 1) for item in args.reader_setting)),
              'packages': {name: importlib.metadata.version(name) for name in ('pysigma', 'pysigma-backend-elasticsearch', 'pysigma-backend-clickhouse', 'pyarrow')},
              'scope': 'Matched generated query HTTP/JSON latency, full-span eight-pattern fixture; exact and approximate contracts separated. Host source checks/runner/triage/delivery excluded; local S3 and warm metadata/OS permitted.',
              'sessions': []}
    try:
        for index in range(args.sessions):
            out = args.output/str(index)
            out.mkdir()
            record = {'complete': False, 'host_start': host_state(), 'controls': {}, 'profiles': {}}
            report['sessions'].append(record)
            with ComparisonServices(out) as services:
                services.iceberg_reader_settings = report['iceberg_reader_settings']
                record['services'] = services.metadata
                client = Client(services)
                with Iceberg(services, client, out) as ice:
                    admitted = {}
                    for size in (8, args.rows):
                        print(index, 'preparing', size, flush=True)
                        source = prepare(services, ice, client, out, size, LAYOUTS[args.layout])
                        record['source_'+str(size)] = source
                        for workload in WORKLOADS:
                            case, routes, refusals = route_queries(args.binary, workload, source, direct_count=args.direct_count)
                            oracle = expected(case, size)
                            if size == 8:
                                routes = admit_routes(services, case, workload, routes, source, oracle, refusals)
                                admitted[workload] = set(routes)
                                record['controls'][workload] = {'queries': routes, 'refusals': refusals, 'expected': oracle}
                            else:
                                routes = {name: route for name, route in routes.items() if name in admitted[workload]}
                                if set(routes) != admitted[workload]:
                                    raise ValueError('Previously admitted conversion disappeared')
                                profile = {'queries': routes, 'refusals': record['controls'][workload]['refusals'],
                                           'expected': oracle, 'executions': []}
                                record['profiles'][workload] = profile
                                for iteration in range(args.warmups+args.samples):
                                    names = list(routes)
                                    shift = iteration % len(names)
                                    for name in names[shift:]+names[:shift]:
                                        record['active_sample'] = [workload, iteration, name]
                                        before = host_state()
                                        actual, sample = timed(services, case, routes[name], source)
                                        admit(actual, oracle)
                                        sample.update(route=name, iteration=iteration, warmup=iteration < args.warmups,
                                                      host_before=before, host_after=host_state())
                                        profile['executions'].append(sample)
                                profile['medians_ms'] = {name: statistics.median(s['wall_ns']/1e6 for s in profile['executions'] if s['route'] == name and not s['warmup']) for name in routes}
                                print(index, workload, {name: round(value, 2) for name, value in profile['medians_ms'].items()}, flush=True)
                            save(out/'report.json', record)
                    services.query_settings = {}
                    record['counters'] = client.counters()
                    samples = [sample for p in record['profiles'].values() for sample in p['executions'] if sample['tier'] != 'elastic']
                    verify_counters(record['counters'], samples)
                    record['allocator'] = client.rows('SELECT stats FROM system.jemalloc_stats')[0]
                    record['host_end'] = host_state()
                    record.pop('active_sample', None)
                    save(out/'report.json', record)
            record['complete'] = True
            save(out/'report.json', record)
            save(args.output/'report.json', report)
        report['complete'] = True
    except BaseException as error:
        report['failure'] = {'causes': error_record(error), 'details': failure_details(error)}
        raise
    finally:
        save(args.output/'report.json', report)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--layout', choices=tuple(LAYOUTS), default='baseline')
    parser.add_argument('--direct-count', action=argparse.BooleanOptionalAction, default=True,
                        help='Generate scalar RSigma detection counts (use --no-direct-count for the wrapped-row baseline)')
    parser.add_argument('--reader-setting', action='append', default=[], metavar='NAME=VALUE')
    parser.add_argument('--rows', type=int, choices=(8192, 1000000), default=1000000)
    parser.add_argument('--sessions', type=int, choices=(1, 2), default=2)
    parser.add_argument('--samples', type=int, choices=range(1, 11), default=7)
    parser.add_argument('--warmups', type=int, choices=(1, 2), default=2)
    run(parser.parse_args())
