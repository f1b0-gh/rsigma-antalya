#!/usr/bin/env python3
"""Full-output Iceberg batch sizing over a fixed 64-rule catalog.

Defaults exercise the default grouping limit. Sizes 32/64 explicitly request the
larger supported cap through the exporter; every generated query is retained.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import time
from detection_batch_scale import cases, dispatched, oracle, SIZES
from iceberg import Iceberg
from iceberg_access import upload
from iceberg_runner import IcebergServices, RunnerClient, prepared_query, require_counters
from run_iceberg_access import write_arrow
from run_iceberg_runner import export, save
from source_evidence import snapshot as snapshot_sources
from harness import Query, measure, failure_details
from conversion import error_record


def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    snapshot_sources(args.output)
    report = {'complete': False, 'sizes': args.sizes, 'profiles': {},
              'scope': '64 fixed detections, exact full rows and overlaps; Iceberg on local S3, 4 GiB/two CPUs; HTTP/JSON execution timing, not Rust Arrow lifecycle or Elasticsearch',
              'exporter_sha256': hashlib.sha256(args.exporter.read_bytes()).hexdigest(),
              'host_load_start': os.getloadavg()}
    try:
        with IcebergServices(args.output) as services:
            client = RunnerClient(services)
            with Iceberg(services, client, args.output) as ice:
                paths = []
                report['footers'] = []
                for part in range(4):
                    path = args.output / f'{part}.parquet'
                    report['footers'].append(write_arrow(path, range(part*16384, (part+1)*16384)))
                    object_path = f's3://warehouse/staging/scale-{part}.parquet'
                    upload(ice, path, object_path)
                    path.unlink()
                    paths.append(object_path)
                ice.import_files(paths, 'scale')
                metadata = ice.observe('namespaces/logs/tables/scale')['metadata']
                snapshot = metadata['current-snapshot-id']
                columns = [r[:2] for r in client.rows('DESCRIBE TABLE exp_ice.`logs.scale`', {'iceberg_snapshot_id': str(snapshot)})[0]]
                report['metadata'] = metadata
                measured = []
                for family, window in [('literal', 512), ('literal', 8192), ('regex', 8192), ('dense', 512)]:
                    name = f'{family}-{window}'
                    fixture = {'database': 'exp_ice', 'table': 'logs.scale', 'table_uuid': metadata['table-uuid'],
                               'snapshot_id': snapshot, 'columns': columns, 'cases': cases(family, window, args.sizes)}
                    source = args.output / (name+'-fixture.json')
                    exported = args.output / (name+'-sql.json')
                    save(source, fixture)
                    export(args.exporter, source, exported)
                    groups = {str(size): [] for size in args.sizes}
                    for case in json.loads(exported.read_text()):
                        size = case['name'].partition('-')[0]
                        if size == '1':
                            groups[size].extend((prepared_query(q, snapshot), [q['rule_id']]) for q in case['queries'])
                        else:
                            groups[size].append((prepared_query(case['batch'], snapshot), case['batch']['members']))
                    expected = oracle(family, window)

                    def execute(route):
                        started = time.perf_counter_ns()
                        rows, query_ids, response_bytes = [], [], 0
                        for query, members in groups[route.sql]:
                            raw, query_id = client.raw(query.sql+' FORMAT JSON', query.settings)
                            response_bytes += len(raw)  # This fixture emits only ASCII JSON.
                            data = json.loads(raw)['data']
                            rows.extend([(members[0], row) for row in data] if route.sql == '1' else dispatched(data, members))
                            query_ids.append(query_id)
                        elapsed = time.perf_counter_ns() - started
                        return sorted(rows, key=lambda item: (item[0], item[1]['id'])), {'wall_ns': elapsed, 'query_ids': query_ids, 'response_bytes': response_bytes}

                    record = measure(execute, {str(size): Query(str(size)) for size in args.sizes}, expected, warmups=1, repeats=args.samples)
                    # Full oracle admission happened for every execution. Retain its
                    # digest rather than repeating tens of MB of deterministic payload.
                    record.pop('expected')
                    record['expected_rows'] = len(expected)
                    record['oracle_sha256'] = hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest()
                    record['sql_bytes'] = {size: [len(q.sql.encode()) for q, _ in group] for size, group in groups.items()}
                    report['profiles'][name] = record
                    measured.extend(qid for samples in record['samples'].values() for sample in samples for qid in sample['query_ids'])
                    print(name, {size: round(v['median_ns']/1e6, 2) for size, v in record['summaries'].items()}, flush=True)
                    save(args.output/'report.json', report)
                report['counters'] = client.counters()
                require_counters(report['counters'], measured)
                by_id = {row[0]: row for row in report['counters']['rows']}
                for record in report['profiles'].values():
                    record['physical_medians'] = {}
                    for size, samples in record['samples'].items():
                        totals = []
                        for sample in samples:
                            rows = [by_id[qid] for qid in sample['query_ids']]
                            totals.append({'server_ms_sum': sum(row[1] for row in rows),
                                           'read_rows_sum': sum(row[2] for row in rows),
                                           'read_bytes_sum': sum(row[3] for row in rows),
                                           'query_memory_peak': max(row[4] for row in rows),
                                           'parquet_groups_sum': sum(row[5].get('ParquetReadRowGroups', 0) for row in rows),
                                           's3_requests_sum': sum(row[5].get('S3ReadRequestsCount', 0) for row in rows)})
                        record['physical_medians'][size] = {key: statistics.median(item[key] for item in totals) for key in totals[0]}
        report['complete'] = True
    except BaseException as error:
        report['failure'] = {'causes': error_record(error), 'details': failure_details(error)}
        raise
    finally:
        report['host_load_end'] = os.getloadavg()
        save(args.output/'report.json', report)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--exporter', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--sizes', type=int, nargs='+', choices=SIZES, default=[1, 2, 4, 8, 16])
    parser.add_argument('--samples', type=int, choices=range(3, 8), default=3)
    run(parser.parse_args())
