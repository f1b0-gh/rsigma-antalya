"""Validate complete evidence before applying the unchanged 5% acceptance bound."""
import argparse
from collections import defaultdict
import json
import math
from pathlib import Path
import random
import statistics
from support import require, sample_quality, digest


def validate(report, manifest):
    for key in ('contract', 'binary_sha256', 'harness_sha256', 'physical_cpus'):
        require(report[key] == manifest[key], f'unbound {key}')
    require(report['status'] == 'passed', 'incomplete campaign or output audit')
    c = manifest['contract']
    require(bool(c['profiles']), 'empty workload contract')
    require(c['warmups'] == 2 and c['minimum_seconds'] >= 1, 'weakened warmup/duration contract')
    require(set(manifest['workloads']) == set(c['profiles']), 'missing workload identities')
    problems = []
    if c['events'] < 500000: problems.append('event inventory below qualification minimum')
    if report['diagnostic']: problems.append('diagnostic campaign cannot qualify')
    if not report['preflight']['acceptable']: problems.append('host preflight failed')
    if c['sessions'] < 2 or c['control_blocks'] < 4 or c['comparison_blocks'] < 8:
        problems.append('insufficient sessions/blocks for qualification')
    expected = {(stage, session, profile, variant) for stage in ('control', 'comparison')
                for session in range(c['sessions']) for profile in c['profiles'] for variant in ('baseline', 'candidate')}
    seen = set()
    workload_hashes = {}
    for run in report['runs']:
        key = (run['stage'], run['session'], run['profile'], run['variant'])
        require(key in expected and key not in seen, 'duplicate/unexpected run')
        seen.add(key)
        variant = 'baseline' if run['stage'] == 'control' else run['variant']
        require(run['binary_sha256'] == manifest['binary_sha256'][variant], 'substituted binary')
        blocks = c[f"{run['stage']}_blocks"]
        require(run['status'] == 'passed' and run['verified_alerts'] == (2 * blocks + c['warmups']) * (c['events'] // 10),
                'unverified output inventory')
        require(len(run['warmups']) == c['warmups'], 'missing warmup evidence')
        for sample in run['warmups']:
            require(sample['events'] == c['events'] and sample['output_rows'] == c['events'] // 10
                    and sample['workload_sha256'] == manifest['workloads'][run['profile']], 'wrong warmup workload')
            require(sample['quality'] == sample_quality(sample, c, manifest['physical_cpus']), 'inconsistent warmup quality')
        observations = set()
        for s in run['samples']:
            identity = s['block'], s['occurrence']
            require(identity not in observations and 0 <= identity[0] < blocks and identity[1] in (0, 1), 'duplicate/invalid sample')
            observations.add(identity)
            require(s['events'] == c['events'] and s['output_rows'] == c['events'] // 10, 'wrong sample inventory')
            for clock in ('cpu_ms', 'wall_ms', 'acceptance_p95_ms'):
                require(math.isfinite(s[clock]) and s[clock] > 0, 'nonfinite/nonpositive clock')
            workload_hashes.setdefault(run['profile'], s['workload_sha256'])
            require(s['workload_sha256'] == workload_hashes[run['profile']], 'substituted workload')
            require(s['workload_sha256'] == manifest['workloads'][run['profile']], 'unbound workload')
            quality = sample_quality(s, c, manifest['physical_cpus'])
            require(s['quality'] == quality, 'sample quality disagrees with telemetry')
            if not quality['acceptable']: problems.append(f'contaminated sample {key}/{identity}')
            if min(s['cpu_ms'], s['wall_ms']) < c['minimum_seconds'] * 1000:
                problems.append(f'short sample {key}/{identity}')
        require(len(observations) == 2 * blocks, 'missing sample')
    require(seen == expected, 'missing run')
    return problems


def bootstrap(groups, hierarchical):
    rng = random.Random(20261127)
    pooled = [x for g in groups for x in g]
    draws = []
    for _ in range(4000):
        if hierarchical:
            selected = [x for g in rng.choices(groups, k=len(groups)) for x in rng.choices(g, k=len(g))]
        else:
            selected = rng.choices(pooled, k=len(pooled))
        draws.append(math.exp(sum(selected) / len(selected)))
    draws.sort()
    return [draws[100], draws[3899]]


def decide(report):
    raw = defaultdict(lambda: defaultdict(dict))
    for run in report['runs']:
        for s in run['samples']:
            key = (run['session'], s['block'], s['occurrence'])
            raw[(run['stage'], run['profile'])][run['variant']][key] = s
    summaries = {}
    for (stage, profile), variants in raw.items():
        metrics = {}
        for clock in ('cpu_ms', 'wall_ms', 'acceptance_p95_ms'):
            blocks = defaultdict(list)
            for key in sorted(variants['baseline']):
                blocks[key[:2]].append(math.log(variants['candidate'][key][clock] / variants['baseline'][key][clock]))
            groups = defaultdict(list)
            for (session, _), pairs in blocks.items():
                groups[session].append(sum(pairs) / len(pairs))
            logs = [x for g in groups.values() for x in g]
            iid = bootstrap(list(groups.values()), False)
            hierarchical = bootstrap(list(groups.values()), True)
            metrics[clock] = {'ratio': math.exp(sum(logs) / len(logs)), 'block_95': iid,
                              'session_block_95': hierarchical,
                              'sessions': {str(k): math.exp(sum(g) / len(g)) for k, g in groups.items()}}
        summaries[f'{stage}/{profile}'] = metrics
    decisions = {}
    for profile in report['contract']['profiles']:
        decisions[profile] = {}
        for clock in ('cpu_ms', 'wall_ms'):
            a = summaries[f'control/{profile}'][clock]
            b = summaries[f'comparison/{profile}'][clock]
            bounds = a['block_95'] + a['session_block_95']
            control = .98 <= a['ratio'] <= 1.02 and min(bounds) >= .95 and max(bounds) <= 1.05
            comparison = max(b['block_95'][1], b['session_block_95'][1], *b['sessions'].values()) <= 1.05
            decisions[profile][clock] = {'control_acceptable': control, 'within_bound': comparison}
    return {'timing': summaries, 'decisions': decisions,
            'qualified': all(x['control_acceptable'] and x['within_bound'] for v in decisions.values() for x in v.values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = json.loads(args.report.read_text())
    problems = validate(report, json.loads(args.manifest.read_text()))
    result = decide(report)
    result['analysis_sha256'] = digest(__file__)
    result['report_sha256'] = digest(args.report)
    result['manifest_sha256'] = digest(args.manifest)
    result['admission_problems'] = problems
    result['qualified'] = result['qualified'] and not problems
    with args.output.open('x') as stream:
        json.dump(result, stream, indent=2)
    print(json.dumps({'qualified': result['qualified'], 'admission_problem_count': len(problems),
                      'decisions': result['decisions']}, indent=2))
    return 0 if result['qualified'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
