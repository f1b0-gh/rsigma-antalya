#!/usr/bin/env python3
"""Combined Iceberg detection optimizations, bounded concurrency, complete payloads.

Measures SQL HTTP/JSON and fresh source guards, not Rust Arrow admission,
triage, alert-envelope serialization, delivery, or an Elasticsearch comparison.
"""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import time
from types import SimpleNamespace
import requests
import common
from conversion import error_record
from detection_batch_scale import dispatched
from harness import equivalent, failure_details
from iceberg import Iceberg
from iceberg_access import upload, inspect_manifest, timestamp_metrics, require_access_counters
from iceberg_combined import (BASE_MICROS, concurrent_jobs, fixture_cases, oracle, rows_for,
                              verify_observation, verify_metrics, verify_jobs, verify_physical)
from iceberg_runner import IcebergServices, RunnerClient, prepared_query
from run_iceberg_runner import export, save
from source_evidence import snapshot as snapshot_sources


ROUTES = {
    'interleaved-individual-c1': ('interleaved', 1, False, 1),
    'clustered-individual-c1': ('clustered', 1, False, 1),
    'clustered-batch16-c1': ('clustered', 16, False, 1),
    'pinned-batch16-c1': ('clustered', 16, True, 1),
    'pinned-batch16-c2': ('clustered', 16, True, 2),
    'pinned-batch16-c4': ('clustered', 16, True, 4),
}


def host_state():
    return {'loadavg': os.getloadavg(), 'cpu_pressure': Path('/proc/pressure/cpu').read_text(),
            'memory_pressure': Path('/proc/pressure/memory').read_text()}


def guard_settings(snapshot):
    return {'max_threads': '1', 'max_memory_usage': '67108864', 'max_execution_time': '1',
            'max_result_rows': '65', 'result_overflow_mode': 'throw',
            'timeout_overflow_mode': 'throw', 'iceberg_snapshot_id': str(snapshot)}


def write_file(path, ids):
    import pyarrow as pa
    import pyarrow.parquet as pq
    values = rows_for(ids)
    for row in values:
        number = int(row['id'])
        row['ts'] = BASE_MICROS + number*1_000_000 + number % 7
    schema = pa.schema([pa.field(name, kind, nullable=False) for name, kind in [
        ('id', pa.string()), ('ts', pa.timestamp('us', tz='UTC')), ('tenant', pa.string()),
        ('E', pa.string()), ('wide', pa.string()), ('payload', pa.string())]])
    pq.write_table(pa.Table.from_pylist(values, schema=schema), path, row_group_size=4096,
                   data_page_size=8192, write_page_index=True, use_dictionary=['tenant', 'E'], compression='zstd')
    meta = pq.read_metadata(path)
    bounds = []
    for index in range(meta.num_row_groups):
        stats = meta.row_group(index).column(1).statistics
        if stats is None or stats.null_count != 0 or not stats.has_min_max:
            raise ValueError('Fixture lacks timestamp/null statistics')
        bounds.append([stats.min.isoformat(), stats.max.isoformat()])
    return {'rows': meta.num_rows, 'bytes': path.stat().st_size, 'row_groups': meta.num_row_groups,
            'lower_micros': min(meta.row_group(i).column(1).statistics.min_raw for i in range(meta.num_row_groups)),
            'upper_micros': max(meta.row_group(i).column(1).statistics.max_raw for i in range(meta.num_row_groups)),
            'timestamp_bounds': bounds, 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}


def percentiles(values):
    values = sorted(values)
    if not values:
        raise ValueError('No admitted samples')
    return {'median': statistics.median(values), 'p95': values[(95*len(values)+99)//100-1],
            'max': values[-1], 'n': len(values)}


def prepare(ice, client, args, out, report):
    documents = {}
    report['preparation'] = {}
    for layout in ('interleaved', 'clustered'):
        started = time.perf_counter_ns()
        paths, footers = [], []
        for part in range(16):
            ids = range(part, args.rows, 16) if layout == 'interleaved' else range(part*args.rows//16, (part+1)*args.rows//16)
            path = out / f'{layout}-{part}.parquet'
            footers.append(write_file(path, ids))
            if footers[-1]['rows'] != len(ids):
                raise ValueError('Writer changed fixture row count')
            target = f's3://warehouse/staging/{layout}-{part}.parquet'
            upload(ice, path, target)
            path.unlink()
            paths.append(target)
        ice.import_files(paths, layout)
        documents[layout] = ice.observe('namespaces/logs/tables/'+layout)
        metadata = documents[layout]['metadata']
        entries = inspect_manifest(client, metadata)
        schema = next(s for s in metadata['schemas'] if s['schema-id'] == metadata['current-schema-id'])
        metrics = timestamp_metrics(schema, entries, BASE_MICROS, BASE_MICROS+args.rows*1_000_000-1)
        verify_metrics(metrics, dict(zip(paths, footers)))
        report['preparation'][layout] = {'wall_ns': time.perf_counter_ns()-started, 'footers': footers,
                                       'metadata': documents[layout], 'entries': entries, 'timestamp_metrics': metrics}
        save(out/'report.json', report)
    doc = documents['clustered']
    source, exported = out/'pin-input.json', out/'pin.json'
    save(source, doc)
    began = time.perf_counter_ns()
    subprocess.run([str(args.pin_exporter.resolve()), '--exact', 'export_read_pin_fixture', '--ignored'],
                   env=dict(os.environ, RSIGMA_PIN_INPUT=str(source.resolve()), RSIGMA_PIN_OUTPUT=str(exported.resolve())),
                   capture_output=True, check=True, timeout=30)
    pin = json.loads(exported.read_text())
    url = 'http://rustfs:9000/'+doc['metadata']['location'].removeprefix('s3://')
    client.raw(f"CREATE NAMED COLLECTION fixture_ice AS url='{url}',access_key_id='rsigmaprobe',secret_access_key='rsigmaprobe-secret'")
    client.raw(pin['ddl'], {'iceberg_snapshot_id': str(doc['metadata']['current-snapshot-id'])})
    report['pin_preparation_ns'] = time.perf_counter_ns()-began
    report['pin'] = pin
    schemas = {}
    for layout, document in documents.items():
        schemas[layout] = [r[:2] for r in client.rows('DESCRIBE TABLE exp_ice.`logs.'+layout+'`',
            {'iceberg_snapshot_id': str(document['metadata']['current-snapshot-id'])})[0]]
    equivalent(schemas['interleaved'], schemas['clustered'])
    equivalent([r[:2] for r in client.rows('DESCRIBE TABLE default.pinned')[0]], schemas['clustered'])
    physical = client.rows("SELECT toString(t.uuid),t.engine,t.engine_full,c.name,c.type FROM system.tables t INNER JOIN system.columns c ON t.database=c.database AND t.name=c.table WHERE t.database='default' AND t.name='pinned' ORDER BY c.position LIMIT 65",
                           guard_settings(doc['metadata']['current-snapshot-id']))[0]
    # Flat String/DateTime64 types have identical spelling in both interfaces on
    # the pinned build. Preserve exact text; do not normalize quoted whitespace.
    columns = schemas['clustered']
    report['physical_admission'] = {'columns': columns, 'observed': physical}
    save(out/'report.json', report)
    verify_physical(physical, columns, pin)
    return documents, schemas, physical


def export_groups(args, out, documents, schemas, start, end, start_offset, end_offset):
    groups = {}
    for layout, size, pinned, _ in ROUTES.values():
        key = (layout, size, pinned)
        if key in groups:
            continue
        doc = documents[layout]['metadata']
        fixture = {'database': 'default' if pinned else 'exp_ice', 'table': 'pinned' if pinned else 'logs.'+layout,
                   'table_uuid': doc['table-uuid'], 'snapshot_id': doc['current-snapshot-id'],
                   'columns': schemas[layout], 'cases': fixture_cases(start, end, size, start_offset, end_offset)}
        stem = f'{start}-{end}-{layout}-{size}-{pinned}'
        source, output = out/(stem+'-input.json'), out/(stem+'-sql.json')
        save(source, fixture)
        export(args.exporter, source, output)
        queries = []
        for case in json.loads(output.read_text()):
            if size == 1:
                queries.extend((prepared_query(q, doc['current-snapshot-id']), [q['rule_id']]) for q in case['queries'])
            else:
                queries.append((prepared_query(case['batch'], doc['current-snapshot-id']), case['batch']['members']))
        verify_jobs(queries, size)
        groups[key] = queries
    return groups


def execute(services, catalog_base, documents, schemas, physical, route, jobs):
    layout, size, pinned, concurrency = ROUTES[route]
    accepted = documents[layout]

    @contextmanager
    def worker():
        with requests.Session() as session:
            session.trust_env = False
            client = RunnerClient(SimpleNamespace(session=session, ch=services.ch))

            def one(job):
                query, members = job
                response = session.get(catalog_base+layout, headers={'Authorization': 'Bearer rsigma-fixture-token'}, timeout=5)
                response.raise_for_status()
                verify_observation(response.json(), accepted, pinned)
                guard_options = guard_settings(accepted['metadata']['current-snapshot-id'])
                if pinned:
                    observed, guard = client.rows("SELECT toString(t.uuid),t.engine,t.engine_full,c.name,c.type FROM system.tables t INNER JOIN system.columns c ON t.database=c.database AND t.name=c.table WHERE t.database='default' AND t.name='pinned' ORDER BY c.position LIMIT 65", guard_options)
                    equivalent(observed, physical)
                else:
                    observed, guard = client.rows('DESCRIBE TABLE exp_ice.`logs.'+layout+'`', guard_options)
                    equivalent([r[:2] for r in observed], schemas[layout])
                raw, query_id = client.raw(query.sql+' FORMAT JSON', query.settings)
                data = json.loads(raw)['data']
                rows = [(members[0], row) for row in data] if size == 1 else dispatched(data, members)
                return rows, {'query_id': query_id, 'schema_query_id': guard['query_id'],
                              'response_bytes': len(raw.encode()), 'host_catalogue_requests': 1}
            yield one

    results, timing, elapsed = concurrent_jobs(jobs, concurrency, worker)
    rows = [row for result, _ in results for row in result]
    rows.sort(key=lambda item: (item[0], item[1]['id']))
    # Sorting is the oracle's comparison normalization, outside execution time.
    return rows, {'wall_ns': elapsed, 'requests': [dict(stats, **clock) for (_, stats), clock in zip(results, timing)],
                  'response_bytes': sum(stats['response_bytes'] for _, stats in results)}


def qualify_counters(report, counters):
    by_id = {r[0]: r for r in counters.get('rows', [])}
    all_ids = [request['query_id'] for case in report['profiles'].values()
               for sample in case['executions'] for request in sample['requests']]
    require_access_counters(counters, all_ids)
    for profile in report['profiles'].values():
        for sample in profile['executions']:
            pinned = ROUTES[sample['route']][2]
            totals = {'engine_catalogue_requests': 0, 'files': 0, 'row_groups': 0}
            for role in ('guard', 'select'):
                totals.update({role+'_s3_requests': 0, role+'_logical_read_bytes': 0,
                               role+'_server_ms_sum': 0, role+'_query_memory_peak': 0})
            for request in sample['requests']:
                for key, role in (('schema_query_id', 'guard'), ('query_id', 'select')):
                    if request[key] not in by_id:
                        raise ValueError('Missing guard/data query counter')
                    row = by_id[request[key]]
                    count = row[5].get('DataLakeRestCatalogGetTableMetadata', 0)
                    if count != (0 if pinned else 1):
                        raise ValueError('Unexpected catalogue request count')
                    totals['engine_catalogue_requests'] += count
                    totals[role+'_s3_requests'] += row[5].get('S3ReadRequestsCount', 0)
                    totals[role+'_logical_read_bytes'] += row[3]
                    totals[role+'_server_ms_sum'] += row[1]
                    totals[role+'_query_memory_peak'] = max(totals[role+'_query_memory_peak'], row[4])
                row = by_id[request['query_id']]
                events = row[5]
                files, requests = events.get('EngineFileLikeReadFiles', 0), events.get('S3ReadRequestsCount', 0)
                pruned = sum(events.get(key, 0) for key in ('ParquetPrunedRowGroups', 'IcebergMinMaxIndexPrunedFiles', 'IcebergPartitionPrunedFiles'))
                if (files == 0 and pruned == 0) or (files > 0 and requests <= 0):
                    raise ValueError('Missing physical file/object-store activity evidence')
                totals['files'] += files
                totals['row_groups'] += events.get('ParquetReadRowGroups', 0)
            sample['physical'] = totals


def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    report = {'complete': False, 'scope': __doc__, 'rows': args.rows, 'sessions': [],
              'source_hashes': snapshot_sources(args.output), 'exporter_hashes': {
                  name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in
                  [('queries', args.exporter), ('pin', args.pin_exporter)]}}
    try:
        for session in range(args.sessions):
            out = args.output / str(session)
            out.mkdir()
            record = {'complete': False, 'profiles': {}, 'host_start': host_state()}
            report['sessions'].append(record)
            with IcebergServices(out) as services:
                client = RunnerClient(services)
                with Iceberg(services, client, out) as ice:
                    documents, schemas, physical = prepare(ice, client, args, out, record)
                    catalog_base = 'http://'+ice.address(ice.catalog)+':5000/v1/namespaces/logs/tables/'
                    boundary = (args.rows//16-16, args.rows//16+496)
                    windows = [('active', 0, min(8192, args.rows//4), 0, 0),
                               ('boundary', *boundary, boundary[0]%7+1, boundary[1]%7+1)]
                    # Each source/rule combination is exported before any timing.
                    prepared = {name: export_groups(args, out, documents, schemas, start, end, lo, hi) for name, start, end, lo, hi in windows}
                    for name, start, end, lo, hi in windows:
                        expected = oracle(start, end, lo, hi)
                        lower, upper = BASE_MICROS+start*1_000_000+lo, BASE_MICROS+end*1_000_000+hi
                        candidates = {}
                        for layout in ('interleaved', 'clustered'):
                            metrics = record['preparation'][layout]['timestamp_metrics']
                            candidates[layout] = [m['path'] for m in metrics if m['lower_micros'] < upper and m['upper_micros'] >= lower]
                        case = {'window_micros': [lower, upper], 'manifest_candidates': candidates, 'expected_rows': len(expected),
                                'oracle_sha256': hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest(), 'executions': []}
                        record['profiles'][name] = case
                        for iteration in range(args.warmups+args.samples):
                            order = list(ROUTES)
                            offset = iteration % len(order)
                            for route in order[offset:]+order[:offset]:
                                layout, size, pinned, _ = ROUTES[route]
                                record['active_sample'] = {'profile': name, 'iteration': iteration, 'route': route}
                                host_before = host_state()
                                actual, sample = execute(services, catalog_base, documents, schemas, physical,
                                                         route, prepared[name][layout, size, pinned])
                                equivalent(actual, expected)
                                sample.update(route=route, warmup=iteration < args.warmups, iteration=iteration,
                                              host_before=host_before, host_after=host_state())
                                case['executions'].append(sample)
                                print(session, name, iteration, route, round(sample['wall_ns']/1e6, 2), 'ms', flush=True)
                                save(out/'report.json', record)
                        case['summaries'] = {}
                        for route in ROUTES:
                            samples = [s for s in case['executions'] if s['route'] == route and not s['warmup']]
                            case['summaries'][route] = {'catalog_ms': percentiles([s['wall_ns']/1e6 for s in samples]),
                                'request_service_ms': percentiles([r['service_ns']/1e6 for s in samples for r in s['requests']]),
                                'request_queue_ms': percentiles([r['queue_ns']/1e6 for s in samples for r in s['requests']]),
                                'response_bytes_median': statistics.median(s['response_bytes'] for s in samples)}
                    record['counters'] = client.counters()
                    qualify_counters(record, record['counters'])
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
    parser.add_argument('--exporter', type=Path, required=True)
    parser.add_argument('--pin-exporter', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rows', type=int, choices=(16384, 1048576), default=1048576)
    parser.add_argument('--sessions', type=int, choices=(1, 2), default=2)
    parser.add_argument('--warmups', type=int, choices=(1, 2), default=2)
    parser.add_argument('--samples', type=int, choices=range(1, 21), default=5)
    run(parser.parse_args())
