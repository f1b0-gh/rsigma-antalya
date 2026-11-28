"""Admission and paired block confidence intervals for the declared SQL workload."""

import argparse
from collections import defaultdict
import hashlib
import json
import math
from pathlib import Path
import random
import re

from cases import CASES, expected
from execution import clickhouse_sql
from services import CH_IMAGE, ES_IMAGE
from sql_telemetry import quality, quiet
from storage import DDL, MAPPING

SOURCE_FILES = ('cases.py', 'execution.py', 'services.py', 'storage.py', 'qualify.py',
                'sql_analysis.py', 'sql_telemetry.py', 'requirements.txt')


def source_hashes():
    root = Path(__file__).parent
    return {name: hashlib.sha256((root / name).read_bytes()).hexdigest() for name in SOURCE_FILES}


def select_queries(document, names):
    rows, timed = {}, {}
    for name in names:
        item = document[name]['rsigma_ch']
        for query in (item, item.get('count_query', item)):
            if (query.get('status', 'converted') != 'converted' or query.get('warnings')
                    or not isinstance(query['queries'], list) or len(query['queries']) != 1
                    or not isinstance(query['queries'][0], str)):
                raise ValueError('Expected one admitted generated RSigma query: ' + name)
        rows[name], timed[name] = item, item.get('count_query', item)
    return rows, timed


def query_digest(query):
    return hashlib.sha256(json.dumps(query, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def order(session, block):
    return (['baseline', 'candidate', 'candidate', 'baseline'] if (session + block) % 2 == 0
            else ['candidate', 'baseline', 'baseline', 'candidate'])


def interval(groups, hierarchical):
    rng = random.Random(20261128)
    pooled = [x for group in groups for x in group]
    draws = []
    for _ in range(4000):
        sample = ([x for group in rng.choices(groups, k=len(groups))
                   for x in rng.choices(group, k=len(group))]
                  if hierarchical else rng.choices(pooled, k=len(pooled)))
        draws.append(math.exp(sum(sample) / len(sample)))
    draws.sort()
    return [draws[100], draws[3899]]


def summarize(groups):
    means = [math.exp(sum(g) / len(g)) for g in groups]
    pooled = [x for g in groups for x in g]
    return {'ratio': math.exp(sum(pooled) / len(pooled)), 'sessions': means,
            'block_95': interval(groups, False), 'session_block_95': interval(groups, True)}


def analyze(report):
    problems = []
    def require(condition, message):
        if not condition:
            raise ValueError(message)
    try:
        require(report['format'] == 'rsigma.sql-nonregression/1' and report['complete'],
                'Incomplete SQL campaign')
        require(not ({'failure', 'refusal'} & report.keys()), 'Campaign contains an earlier failure/refusal')
        require(not report['diagnostic'], 'Diagnostic runs cannot qualify')
        c = report['contract']
        require(2 <= c['sessions'] <= 10 and c['warmups'] == 2
                and 4 <= c['control_blocks'] <= 100 and 8 <= c['comparison_blocks'] <= 100
                and 1 <= c['queries_per_arm'] <= 10000 and 10000 <= c['rows'] <= 1000000,
                'Insufficient or invalid measurement contract')
        require(c['cases'] and len(set(c['cases'])) == len(c['cases']), 'Empty/duplicate case inventory')
        preflight = report['preflight']
        host = quiet(preflight['before'], preflight['after'])
        require(host['acceptable'] and host['seconds'] >= 3, 'Host preflight refused or too short')
        require(report['source_sha256'] == source_hashes(), 'Missing or changed collector source')
        require(report['schema'] == {'antalya': DDL, 'elasticsearch': MAPPING}, 'Changed physical schema')
        pins = re.findall(r'^([A-Za-z0-9_.-]+)==([^\s]+)',
                          (Path(__file__).parent / 'requirements.txt').read_text(), re.M)
        packages = {name.lower().replace('_', '-'): version for name, version in report['packages'].items()}
        require(all(packages.get(name.lower().replace('_', '-')) == version for name, version in pins),
                'Python dependencies do not match the retained lock')
        for variant in ('baseline', 'candidate'):
            raw = report['input_json'][variant]
            require(hashlib.sha256(raw.encode()).hexdigest() == report['input_sha256'][variant],
                    'Unbound frozen conversion input')
            rows, timed = select_queries(json.loads(raw), c['cases'])
            require(all(report['control_queries'][name][variant] == rows[name]
                        and report['queries'][name][variant] == timed[name] for name in c['cases']),
                    'Changed selected conversion or count query')
        require(set(report['queries']) == set(report['control_queries']) == set(c['cases']),
                'Query inventory mismatch')
        require([s['session'] for s in report['sessions']] == list(range(c['sessions'])),
                'Missing, duplicate or reordered session')
        ratios = {name: {stage: [] for stage in ('control', 'comparison')} for name in c['cases']}
        inventories = set()
        networks = set()
        versions = set()
        last_end = preflight['after']['monotonic_ns']
        for session in report['sessions']:
            require(not ({'failure', 'refusal'} & session.keys()), 'Session contains a failure/refusal')
            require(set(session['cases']) == set(c['cases']), 'Missing case')
            network = session['services']['network']
            require(network not in networks, 'Sessions reuse a service instance')
            networks.add(network)
            services = session['services']
            require(services['images'] == {'antalya': CH_IMAGE, 'elasticsearch': ES_IMAGE}
                    and services['limits'] == {'cpus': 2, 'memory_bytes': 1536 * 1024**2,
                        'swap_extra_bytes': 0, 'es_heap_bytes': 768 * 1024**2}, 'Changed service images or limits')
            versions.add((services['antalya'], services['elasticsearch']['version']['number']))
            require(len(versions) == 1, 'Changed engine versions between sessions')
            initial = session['control_ingestion']
            require(initial['rows'] == 8 and int(initial['ch_counts']['n']) == 8
                    and int(initial['ch_counts']['identities']) == 8, 'Missing eight-row ingestion')
            ingestion = session['ingestion']
            require(ingestion['rows'] == c['rows']
                    and int(ingestion['ch_counts']['n']) == c['rows']
                    and int(ingestion['ch_counts']['identities']) == c['rows'], 'Wrong input inventory')
            inventories.add(ingestion['logical_rows_sha256'])
            require(len(inventories) == 1, 'Changed input bytes between sessions')
            for name in c['cases']:
                case = next(x for x in CASES if x.name == name)
                oracle = json.loads(json.dumps(expected(case, c['rows'])))
                data = session['cases'][name]
                queries = report['queries'][name]
                require(set(queries) == {'baseline', 'candidate'}, 'Invalid comparison arms')
                for variant in queries:
                    control = session['controls'][name][variant]
                    control_oracle = list(case.ids) if case.kind == 'detection' else expected(case, 8)
                    require(json.loads(json.dumps(control['actual'])) == json.loads(json.dumps(control_oracle))
                            and json.loads(json.dumps(control['timed_actual'])) == json.loads(json.dumps(expected(case, 8)))
                            and control['query_sha256'] == query_digest(report['control_queries'][name][variant])
                            and control['timed_query_sha256'] == query_digest(queries[variant]),
                            'Unverified control identities or query')
                    plan = data['plans'][variant]
                    require(plan['executed_sql'] == clickhouse_sql(case, queries[variant])
                            and isinstance(plan['actions'], str) and bool(plan['actions'])
                            and isinstance(plan['pipeline'], str) and bool(plan['pipeline']),
                            'Missing or substituted SQL plan')
                warmups = defaultdict(int)
                for item in data['warmups']:
                    require(item['variant'] in queries and json.loads(json.dumps(item['actual'])) == oracle
                            and item['query_sha256'] == query_digest(queries[item['variant']]),
                            'Unverified warmup')
                    warmups[item['variant']] += 1
                require(dict(warmups) == {'baseline': 2, 'candidate': 2}, 'Missing/duplicate warmup')
                keys = [(stage, block, pos) for stage in ('control', 'comparison')
                        for block in range(c[stage + '_blocks']) for pos in range(4)]
                require([(s['stage'], s['block'], s['position']) for s in data['samples']] == keys,
                        'Missing, duplicate or reordered sample')
                blocks = defaultdict(lambda: defaultdict(list))
                for sample in data['samples']:
                    stage, block, pos = sample['stage'], sample['block'], sample['position']
                    variant = order(session['session'], block)[pos]
                    require(sample['variant'] == variant, 'Wrong paired order')
                    executed = variant if stage == 'comparison' else 'baseline'
                    require(sample['query_sha256'] == query_digest(queries[executed]), 'Substituted query')
                    require(json.loads(json.dumps(sample['actual'])) == oracle and sample['queries'] == c['queries_per_arm'],
                            'Wrong result or query inventory')
                    require(len(sample['timings']) == sample['queries']
                            and all(math.isfinite(t['wall_ns']) and t['wall_ns'] > 0 for t in sample['timings'])
                            and all(t['result_sha256'] == query_digest(oracle) for t in sample['timings'])
                            and sum(t['wall_ns'] for t in sample['timings']) == sample['wall_ns'],
                            'Missing or inconsistent query timings')
                    require(set(sample['before']['containers']) == set(session['container_names']),
                            'Unbound service CPU counters')
                    wall = sample['wall_ns'] / 1e9
                    require(sample['before']['monotonic_ns'] >= last_end, 'Overlapping or reordered observations')
                    last_end = sample['after']['monotonic_ns']
                    q = quality(sample['before'], sample['after'], wall)
                    require(math.isfinite(wall) and 1 <= wall <= q['interval_seconds'],
                            'Short or invalid measurement interval')
                    require(q['acceptable'], 'Contaminated measurement')
                    blocks[(stage, block)][variant].append(wall)
                for stage in ('control', 'comparison'):
                    logs = []
                    for block in range(c[stage + '_blocks']):
                        values = blocks[(stage, block)]
                        logs.append(sum(math.log(x) for x in values['candidate']) / 2
                                    - sum(math.log(x) for x in values['baseline']) / 2)
                    ratios[name][stage].append(logs)
        results = {}
        for name, stages in ratios.items():
            control, comparison = (summarize(stages[s]) for s in ('control', 'comparison'))
            control_bounds = control['block_95'] + control['session_block_95'] + control['sessions']
            stable = (.98 <= control['ratio'] <= 1.02 and min(control_bounds) >= .95
                      and max(control_bounds) <= 1.05)
            within = max(comparison['block_95'][1], comparison['session_block_95'][1],
                         *comparison['sessions']) <= 1.05
            results[name] = {'control': control, 'comparison': comparison,
                             'control_acceptable': stable, 'within_bound': within}
        return {'qualified': all(v['control_acceptable'] and v['within_bound'] for v in results.values()),
                'admission_problems': [], 'cases': results}
    except (KeyError, TypeError, ValueError, StopIteration, OverflowError) as error:
        problems.append({'type': type(error).__name__, 'message': str(error)})
        return {'qualified': False, 'admission_problems': problems, 'cases': {}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    raw = args.report.read_bytes()
    result = analyze(json.loads(raw))
    result['report_sha256'] = hashlib.sha256(raw).hexdigest()
    result['analyzer_sha256'] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    with args.output.open('x') as stream:
        json.dump(result, stream, indent=2)
    return 0 if result['qualified'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
