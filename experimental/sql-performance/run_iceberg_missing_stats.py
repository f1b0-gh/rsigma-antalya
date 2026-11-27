#!/usr/bin/env python3
"""Untimed, real-Iceberg admission control with absent Parquet statistics."""
import argparse
import hashlib
import json
from pathlib import Path
from run_iceberg_runner import export, save
from iceberg_runner import (IcebergServices, RunnerClient, BASE_MICROS, DETECTION,
                            DETECTION_ID, admit, prepared_query, require_counters)
from iceberg import Iceberg
from services import command
from source_evidence import snapshot as snapshot_sources
from conversion import error_record


def verify_absent_statistics(path):
    import pyarrow.parquet as pq
    metadata = pq.read_metadata(path)
    index = metadata.schema.names.index('ts')
    if metadata.num_row_groups == 0:
        raise ValueError('Missing-statistics control requires nonempty row groups')
    for group in range(metadata.num_row_groups):
        if metadata.row_group(group).column(index).statistics is not None:
            raise ValueError('Timestamp statistics unexpectedly present')
    return {'groups_without_statistics': metadata.num_row_groups, 'rows': metadata.num_rows,
            'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}


def run(args):
    import pyarrow as pa
    import pyarrow.parquet as pq
    args.output.mkdir(parents=True, exist_ok=False)
    snapshot_sources(args.output)
    report = {'complete': False, 'pyarrow': pa.__version__, 'routes': {},
              'exporters': {name: hashlib.sha256(binary.read_bytes()).hexdigest()
                            for name, binary in [('baseline', args.baseline), ('current', args.current)]}}
    try:
        schema = pa.schema([pa.field(name, ty, nullable=False) for name, ty in
                           [('id', pa.string()), ('ts', pa.timestamp('us', tz='UTC')),
                            ('tenant', pa.string()), ('E', pa.string()), ('wide', pa.string())]])
        rows = [{'id': str(i), 'ts': BASE_MICROS+i*1000, 'tenant': 'a',
                 'E': 'match' if i % 64 == 0 else 'other',
                 'wide': hashlib.md5(str(i).encode(), usedforsecurity=False).hexdigest().upper()}
                for i in range(4096)]
        path = args.output/'events.parquet'
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, row_group_size=1024,
                       write_statistics=False, write_page_index=False)
        report['footer'] = verify_absent_statistics(path)
        with IcebergServices(args.output) as services:
            client = RunnerClient(services)
            with Iceberg(services, client, args.output) as ice:
                object_path = 'warehouse/staging/events.parquet'
                command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4',
                         'aws:amz:us-east-1:s3', '--user', 'rsigmaprobe:rsigmaprobe-secret',
                         '--upload-file', str(path), 'http://'+ice.address(ice.s3)+':9000/'+object_path])
                ice.import_files(['s3://'+object_path], 'events')
                metadata = ice.observe('namespaces/logs/tables/events')['metadata']
                snapshot = metadata['current-snapshot-id']
                columns = [row[:2] for row in client.rows('DESCRIBE TABLE exp_ice.`logs.events`',
                           {'iceberg_snapshot_id': str(snapshot)})[0]]
                cases = [{'name': name, 'yaml': DETECTION, 'from': BASE_MICROS+lower*1000,
                          'to': BASE_MICROS+upper*1000, 'history': 0}
                         for name, lower, upper in [('selective', 0, 512), ('empty', 4096, 4608)]]
                save(args.output/'fixture.json', {'database': 'exp_ice', 'table': 'logs.events',
                     'table_uuid': metadata['table-uuid'], 'snapshot_id': snapshot,
                     'columns': columns, 'cases': cases})
                query_ids = []
                expected = {'selective': list(range(0, 512, 64)), 'empty': []}
                report['snapshot'] = snapshot
                report['reader_settings'] = client.rows("SELECT name,value FROM system.settings WHERE name IN ('input_format_parquet_filter_push_down','allow_experimental_iceberg_read_optimization')")[0]
                if any(value != '1' for _, value in report['reader_settings']) or len(report['reader_settings']) != 2:
                    raise ValueError('Missing-statistics control requires pruning enabled')
                for route, binary in [('baseline', args.baseline), ('current', args.current)]:
                    exports = export(binary, args.output/'fixture.json', args.output/(route+'-queries.json'))
                    report['routes'][route] = {}
                    for case in cases:
                        exported = next(q for q in exports[case['name']] if q['rule_id'] == DETECTION_ID)
                        query = prepared_query(exported, snapshot)
                        text, query_id = client.raw(query.sql+' FORMAT JSON', query.settings)
                        result = json.loads(text)['data']
                        admit(result, 'detection', expected[case['name']])
                        report['routes'][route][case['name']] = {'rows': result, 'query_id': query_id}
                        query_ids.append(query_id)
                report['counters'] = client.counters()
                require_counters(report['counters'], query_ids)
        report['complete'] = True
    except BaseException as error:
        report['failure'] = error_record(error)
        raise
    finally:
        save(args.output/'report.json', report)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--current', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    run(parser.parse_args())
