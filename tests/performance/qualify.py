#!/usr/bin/env python3
"""Compare frozen RSigma SQL with independent results, A/A controls and host admission."""

import argparse
import hashlib
import importlib.metadata
import json
from pathlib import Path
import platform
import time

from cases import BASE, CASES, expected
from execution import admit, clickhouse_sql, execute
from services import Services
from sql_analysis import analyze, order, query_digest, select_queries, source_hashes
from sql_telemetry import container_groups, probe, snapshot
from storage import DDL, MAPPING, ingest


def arm(services, groups, case, query, oracle, repetitions):
    before = snapshot(groups)
    timings = []
    for _ in range(repetitions):
        actual, timing = execute(services, case, 'rsigma_ch', query)
        admit(actual, oracle)
        timings.append(dict(timing, result_sha256=query_digest(actual)))
    after = snapshot(groups)
    return {'before': before, 'after': after, 'wall_ns': sum(t['wall_ns'] for t in timings),
            'queries': repetitions, 'actual': actual, 'query_sha256': query_digest(query),
            'timings': timings}


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')


def load_queries(path, names):
    raw = path.read_bytes().decode('utf-8')
    document = json.loads(raw)
    rows, timed = select_queries(document, names)
    return rows, timed, hashlib.sha256(raw.encode()).hexdigest(), raw


def session(output, number, cases, row_queries, queries, contract):
    output.mkdir()
    record = {'session': number, 'cases': {}, 'controls': {}}
    with Services(output) as services:
        record['services'] = services.metadata
        record['container_names'] = list(services.names)
        groups = container_groups(services.names)
        record['control_ingestion'] = ingest(services, len(BASE))
        for case in cases:
            record['controls'][case.name] = {}
            for variant in ('baseline', 'candidate'):
                row_query = row_queries[case.name][variant]
                ids, _ = execute(services, case, 'rsigma_ch', row_query,
                                 identities=case.kind == 'detection')
                admit(ids, list(case.ids) if case.kind == 'detection' else expected(case, len(BASE)))
                result, _ = execute(services, case, 'rsigma_ch', queries[case.name][variant])
                admit(result, expected(case, len(BASE)))
                record['controls'][case.name][variant] = {
                    'actual': ids, 'timed_actual': result,
                    'query_sha256': query_digest(row_query),
                    'timed_query_sha256': query_digest(queries[case.name][variant])}
        record['ingestion'] = ingest(services, contract['rows'])
        # Settle the owned table before sampling; preparation is outside query latency.
        services.ch_query('OPTIMIZE TABLE events FINAL')
        deadline = time.monotonic() + 60
        while services.ch_query("SELECT count() FROM system.merges WHERE database=currentDatabase() AND table='events' FORMAT TSVRaw").strip() != '0':
            if time.monotonic() >= deadline:
                raise TimeoutError('Owned table merges did not settle')
            time.sleep(.2)
        for case in cases:
            data = {'warmups': [], 'samples': [], 'plans': {}}
            record['cases'][case.name] = data
            oracle = expected(case, contract['rows'])
            for variant in ('baseline', 'candidate'):
                query = queries[case.name][variant]
                for _ in range(contract['warmups']):
                    actual, timing = execute(services, case, 'rsigma_ch', query)
                    admit(actual, oracle)
                    data['warmups'].append({'variant': variant, 'actual': actual,
                                            'query_sha256': query_digest(query), 'timing': timing})
                executed_sql = clickhouse_sql(case, query)
                data['plans'][variant] = {'executed_sql': executed_sql,
                    'actions': services.ch_query('EXPLAIN actions=1 ' + executed_sql),
                    'pipeline': services.ch_query('EXPLAIN PIPELINE ' + executed_sql)}
            for stage in ('control', 'comparison'):
                for block in range(contract[stage + '_blocks']):
                    for position, variant in enumerate(order(number, block)):
                        query = queries[case.name][variant if stage == 'comparison' else 'baseline']
                        sample = arm(services, groups, case, query, oracle, contract['queries_per_arm'])
                        data['samples'].append(dict(sample, stage=stage, block=block,
                                                    position=position, variant=variant))
                        save(output / 'session.json', record)
            print(f'session={number} case={case.name} complete', flush=True)
        save(output / 'session.json', record)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', type=Path, required=True, help='Prior conversions.json')
    parser.add_argument('--candidate', type=Path, required=True, help='Current conversions.json')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--cases', default='numeric')
    parser.add_argument('--rows', type=int, default=1000000)
    parser.add_argument('--sessions', type=int, default=2)
    parser.add_argument('--control-blocks', type=int, default=4)
    parser.add_argument('--comparison-blocks', type=int, default=8)
    parser.add_argument('--queries-per-arm', type=int, default=100)
    parser.add_argument('--diagnostic', action='store_true', help='Permit a small functional run; never qualifies')
    args = parser.parse_args()
    names = args.cases.split(',')
    by_name = {c.name: c for c in CASES}
    if (len(set(names)) != len(names) or not set(names) <= by_name.keys()
            or not 8 <= args.rows <= 1000000 or not 1 <= args.sessions <= 10
            or not 1 <= args.control_blocks <= 100 or not 1 <= args.comparison_blocks <= 100
            or not 1 <= args.queries_per_arm <= 10000):
        parser.error('Invalid bounded campaign contract')
    rows, queries, identities, inputs = {}, {}, {}, {}
    for variant, path in [('baseline', args.baseline), ('candidate', args.candidate)]:
        row, timed, digest, raw = load_queries(path, names)
        identities[variant] = digest
        inputs[variant] = raw
        for name in names:
            rows.setdefault(name, {})[variant] = row[name]
            queries.setdefault(name, {})[variant] = timed[name]
    args.output.mkdir(parents=True, exist_ok=False)
    contract = {'sessions': args.sessions, 'warmups': 2, 'control_blocks': args.control_blocks,
                'comparison_blocks': args.comparison_blocks, 'queries_per_arm': args.queries_per_arm,
                'rows': args.rows, 'cases': names}
    report = {'format': 'rsigma.sql-nonregression/1', 'complete': False, 'contract': contract,
              'diagnostic': args.diagnostic, 'queries': queries, 'control_queries': rows,
              'input_sha256': identities, 'input_json': inputs, 'sessions': [],
              'schema': {'antalya': DDL, 'elasticsearch': MAPPING},
              'python': platform.python_version(),
              'packages': {d.metadata['Name']: d.version for d in importlib.metadata.distributions()},
              'source_sha256': source_hashes()}
    save(args.output / 'report.json', report)
    try:
        report['preflight'] = probe()
        save(args.output / 'report.json', report)
        if not report['preflight']['acceptable'] and not args.diagnostic:
            report['refusal'] = 'Host preflight refused; no services or timing samples started'
            return 2
        for number in range(args.sessions):
            record = session(args.output / f'session-{number}', number,
                             [by_name[n] for n in names], rows, queries, contract)
            report['sessions'].append(record)
            save(args.output / 'report.json', report)
        report['complete'] = True
    except Exception as error:
        report['failure'] = {'type': type(error).__name__, 'message': str(error)}
        raise
    finally:
        save(args.output / 'report.json', report)
        save(args.output / 'analysis.json', analyze(report))
    return 0 if analyze(report)['qualified'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
