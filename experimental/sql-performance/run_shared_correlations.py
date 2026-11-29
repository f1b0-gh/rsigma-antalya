#!/usr/bin/env python3
"""Compare complete keyed aggregate tuples from three queries and one shared scan.

Compilation, fixture creation and source qualification are outside the timed
interval. Every HTTP call, response decode and member split is inside it.
This does not measure finding payload/evidence or compare with Elasticsearch.
"""
import argparse
import hashlib
import json
from pathlib import Path
import statistics
import subprocess
import time

import common
from cases import expected
from harness import Query, equivalent
from run_iceberg_tuning import (TuningServices, Client, Iceberg, prepare_layout,
                               LAYOUTS, qualify, snapshot_control)
from run_storage_comparison import host_state, snapshot_dependencies
from source_evidence import snapshot
from storage_comparison import WORKLOADS, CASES_BY_NAME, compilation_request

MEMBERS = ('count', 'distinct_exact', 'distinct_hll')


def invoke(binary, request):
    result = subprocess.run([str(binary.resolve())], input=json.dumps(request),
                            text=True, capture_output=True, check=True, timeout=60)
    return json.loads(result.stdout)


def compile_queries(binary, shared_binary, table):
    compiled = {}
    for name, (case, mode) in WORKLOADS.items():
        request = compilation_request(CASES_BY_NAME[case], 'default', table, mode)
        response = invoke(binary, request)
        queries = [sql for group in response['queries'] for sql in group['sql']]
        if len(queries) != 1:
            raise ValueError('Expected one ordinary query per workload')
        compiled[name] = dict(queries=queries, settings=response['settings'], request=request)
    request = compiled['count']['request']
    detection = "title: shared source\nname: source\nlogsource: {category: test}\ndetection: {s: {E|contains: attack}, condition: s}\n"
    documents = [detection]
    for name in MEMBERS:
        kind = 'event_count' if name == 'count' else 'value_count'
        condition = '{gte: 1}' if name == 'count' else '{field: Value, gte: 1}'
        documents.append(f'title: {name}\ncorrelation: {{type: {kind}, rules: [source], group-by: [User], timespan: 10s, window: tumbling, condition: {condition}}}\n')
    shared_request = dict(rules='---\n'.join(documents), options=request['options'],
                          scalar_schema=request['scalar_schema'], modes=['exact', 'exact', 'approx'])
    shared = invoke(shared_binary, shared_request)
    shared['request'] = shared_request
    return compiled, shared


def queries(compiled, shared, settings):
    separate = {}
    for name in MEMBERS:
        metric = 'event_count' if name == 'count' else 'value_count'
        query = compiled[name]
        separate[name] = Query(f"SELECT correlation_bucket,User,{metric} FROM ({query['queries'][0]}) ORDER BY correlation_bucket,User",
                               dict(dict(query['settings']), **settings))
    fused = Query(f"SELECT correlation_bucket,User,__rsigma_rule_key,__rsigma_metric FROM ({shared['sql']}) ORDER BY correlation_bucket,User,__rsigma_rule_key",
                  dict(dict(shared['settings']), **settings))
    return separate, fused


def split_members(rows):
    result = {name: [] for name in MEMBERS}
    for bucket, group, key, metric in rows:
        if key not in result:
            raise ValueError('Unexpected shared member identity')
        result[key].append([bucket, group, metric])
    return result


def run(args):
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    record = dict(complete=False, samples=[], queries={}, plans={}, host_start=host_state(),
                  source_hashes=snapshot(out), dependency_hashes=snapshot_dependencies(out),
                  binary_hashes={str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                                 for p in [args.binary, args.shared_binary]})
    # Include the actual converter source and bridge, not only the exported pin.
    source_files = list((common.ROOT/'local/upstream/rsigma/crates/rsigma-convert/src').rglob('*.rs'))
    source_files += list((common.ROOT/'tests/performance/examples').glob('*.rs'))
    record['converter_source_hashes'] = {str(p.relative_to(common.ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in source_files}
    def save():
        (out/'report.json').write_text(json.dumps(record, indent=2)+'\n')
    try:
        with TuningServices(out) as services:
            record['services'] = services.metadata
            client = Client(services)
            with Iceberg(services, client, out) as ice:
                source = prepare_layout(ice, client, out/'fixture', args.rows, LAYOUTS['time256k'])
                record['source'] = source
                compiled, shared = compile_queries(args.binary, args.shared_binary, source['binding'])
                record['qualification'] = qualify(services, client, source, compiled)
                options = {'iceberg_snapshot_id': str(source['snapshot'])}
                client.raw('CREATE TABLE hot ENGINE=MergeTree ORDER BY id AS SELECT * FROM '+source['binding'], options)
                client.raw('OPTIMIZE TABLE hot FINAL')
                wants = {name: [list(row) for row in expected(CASES_BY_NAME[WORKLOADS[name][0]], args.rows)] for name in MEMBERS}
                for tier in ['iceberg', 'hot']:
                    if tier == 'hot':
                        compiled, shared = compile_queries(args.binary, args.shared_binary, 'hot')
                        options = {}
                    separate, fused = queries(compiled, shared, options)
                    record['queries'][tier] = dict(separate=compiled, shared=shared)
                    record['plans'][tier] = {name: client.plans(query) for name, query in dict(separate, shared=fused).items()}
                    for iteration in range(args.warmups + args.repeats):
                        for variant in (['separate', 'shared'] if iteration % 2 == 0 else ['shared', 'separate']):
                            ids = []
                            started = time.perf_counter_ns()
                            if variant == 'separate':
                                result = {}
                                for name, query in separate.items():
                                    result[name], stats = client.execute(query)
                                    ids.append(stats['engine']['query_id'])
                            else:
                                rows, stats = client.execute(fused)
                                ids.append(stats['engine']['query_id'])
                                result = split_members(rows)
                            elapsed = time.perf_counter_ns() - started
                            equivalent(result, wants)
                            record['samples'].append(dict(tier=tier, variant=variant, iteration=iteration,
                                warmup=iteration < args.warmups, wall_ns=elapsed, query_ids=ids))
                    print(tier, {v: round(statistics.median(s['wall_ns']/1e6 for s in record['samples'] if s['tier'] == tier and s['variant'] == v and not s['warmup']), 2) for v in ['separate', 'shared']}, flush=True)
                    save()
                record['snapshot_controls'] = snapshot_control(ice, client, source, out)
                record['counters'] = client.counters()
                if record['counters']['status'] != 'available':
                    raise ValueError('Missing query counters')
                indexed = {row[0] for row in record['counters']['rows']}
                if any(not set(s['query_ids']) <= indexed for s in record['samples']):
                    raise ValueError('Missing measured query counters')
                record['host_end'] = host_state()
        record['complete'] = True
    finally:
        save()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--shared-binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=1_000_000)
    parser.add_argument('--warmups', type=int, default=2)
    parser.add_argument('--repeats', type=int, default=7)
    args = parser.parse_args()
    if not 8 <= args.rows <= 1_000_000 or not 0 <= args.warmups <= 10 or not 1 <= args.repeats <= 100:
        parser.error('rows 8–1000000, warmups 0–10, repeats 1–100 required')
    run(args)
