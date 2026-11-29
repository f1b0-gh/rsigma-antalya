import copy
import hashlib
import importlib.metadata
import json
import unittest
from unittest.mock import patch

from cases import CASES, expected
from execution import SemanticMismatch, clickhouse_sql
from services import CH_IMAGE, ES_IMAGE
from sql_analysis import analyze, order, query_digest, source_hashes
from sql_telemetry import quality
from storage import DDL, MAPPING
from qualify import arm


def counters(seconds=0, busy=0, owned=0):
    return {
        'monotonic_ns': int(seconds * 1e9), 'client_cpu_ns': 0,
        'ticks_per_second': 100, 'cores': {'0': {'busy': busy, 'iowait': 0, 'steal': 0}},
        'pressure_us': 0,
        'containers': {'engine': {'cpu': {'usage_usec': int(owned * 1e6),
                                         'nr_throttled': 0},
                                  'memory_events': {'oom': 0, 'oom_kill': 0},
                                  'memory_bytes': 1000}},
    }


def report(ratio=1.01, name='numeric', control_ratio=1):
    spec = next(c for c in CASES if c.name == name)
    oracle = expected(spec, 1000000)
    queries = {v: {'queries': [v], 'settings': []} for v in ('baseline', 'candidate')}
    result = {'format': 'rsigma.sql-nonregression/1', 'complete': True,
              'diagnostic': False, 'preflight': {'before': counters(), 'after': counters(3)},
              'contract': {'sessions': 2, 'warmups': 2, 'control_blocks': 4,
                           'comparison_blocks': 8, 'queries_per_arm': 2,
                           'rows': 1000000, 'cases': [name]},
              'queries': {name: queries}, 'control_queries': {name: queries}, 'sessions': []}
    result.update(schema={'antalya': DDL, 'elasticsearch': MAPPING}, source_sha256=source_hashes(),
                  packages={d.metadata['Name']: d.version for d in importlib.metadata.distributions()},
                  input_json={v: json.dumps({name: {'rsigma_ch': q}}) for v, q in queries.items()})
    result['input_sha256'] = {v: hashlib.sha256(raw.encode()).hexdigest() for v, raw in result['input_json'].items()}
    clock = 4.0
    for session in range(2):
        record = {'session': session, 'cases': {name: {'warmups': [], 'samples': []}},
                  'services': {'network': str(session), 'images': {'antalya': CH_IMAGE, 'elasticsearch': ES_IMAGE},
                               'antalya': 'fixture', 'elasticsearch': {'version': {'number': 'fixture'}},
                               'limits': {'cpus': 2, 'memory_bytes': 1536 * 1024**2,
                                          'swap_extra_bytes': 0, 'es_heap_bytes': 768 * 1024**2}},
                  'container_names': ['engine'],
                  'control_ingestion': {'rows': 8, 'ch_counts': {'n': 8, 'identities': 8}},
                  'ingestion': {'rows': 1000000, 'ch_counts': {'n': 1000000, 'identities': 1000000},
                                'logical_rows_sha256': 'fixture'},
                  'controls': {name: {v: {'actual': list(spec.ids) if spec.kind == 'detection' else expected(spec, 8),
                                               'timed_actual': expected(spec, 8),
                                               'query_sha256': query_digest(q),
                                               'timed_query_sha256': query_digest(q)} for v, q in queries.items()}}}
        case = record['cases'][name]
        case['plans'] = {v: {'executed_sql': clickhouse_sql(spec, q), 'actions': 'fixture',
                            'pipeline': 'fixture'} for v, q in queries.items()}
        for variant in queries:
            for _ in range(2):
                case['warmups'].append({'variant': variant, 'actual': oracle,
                                        'query_sha256': query_digest(queries[variant])})
        for stage, blocks in [('control', 4), ('comparison', 8)]:
            for block in range(blocks):
                for position, variant in enumerate(order(session, block)):
                    scale = (ratio if stage == 'comparison' else control_ratio) if variant == 'candidate' else 1
                    end = clock + 2 * scale + .01
                    sample = {'stage': stage, 'block': block, 'position': position,
                              'variant': variant, 'actual': oracle, 'queries': 2,
                              'wall_ns': int(2e9 * scale),
                              'timings': [{'wall_ns': int(1e9 * scale), 'result_sha256': query_digest(oracle)} for _ in range(2)],
                              'query_sha256': query_digest(queries[variant if stage == 'comparison' else 'baseline']),
                              'before': counters(clock, clock / 10, clock / 10),
                              'after': counters(end, end / 10, end / 10)}
                    case['samples'].append(sample)
                    clock = end + .01
        result['sessions'].append(record)
    return result


class Decision(unittest.TestCase):
    def test_stable_pair_passes_and_slow_pair_fails(self):
        self.assertTrue(analyze(report())['qualified'])
        self.assertFalse(analyze(report(1.08))['qualified'])

    def test_missing_duplicate_short_and_contaminated_samples_never_pass(self):
        mutations = [lambda r: r['sessions'][0]['cases']['numeric']['samples'].pop(),
                     lambda r: r['sessions'][0]['cases']['numeric']['samples'].append(
                         copy.deepcopy(r['sessions'][0]['cases']['numeric']['samples'][0])),
                     lambda r: r['sessions'][0]['cases']['numeric']['samples'][0].update(wall_ns=1),
                     lambda r: r['sessions'][0]['cases']['numeric']['samples'][0]['after']['cores']['0'].update(busy=2),
                     lambda r: r.update(diagnostic=True),
                     lambda r: r['sessions'][0]['cases']['numeric']['samples'][0].update(actual=0),
                     lambda r: r['sessions'][0]['cases']['numeric']['samples'][0].update(query_sha256='wrong')]
        for mutate in mutations:
            value = report()
            mutate(value)
            with self.subTest(mutate=mutate):
                self.assertFalse(analyze(value)['qualified'])

    def test_bad_control_blocks_a_favorable_comparison(self):
        self.assertFalse(analyze(report(.8, control_ratio=1.1))['qualified'])

    def test_correlations_agree_in_memory_and_after_json_round_trip(self):
        value = report(name='count')
        self.assertTrue(analyze(value)['qualified'])
        self.assertEqual(analyze(value), analyze(json.loads(json.dumps(value))))

    def test_overlapping_or_padded_intervals_cannot_qualify(self):
        for kind in ('overlap', 'padding', 'short_preflight'):
            with self.subTest(kind=kind):
                value = report()
                samples = value['sessions'][0]['cases']['numeric']['samples']
                if kind == 'overlap':
                    samples[1]['before'] = copy.deepcopy(samples[0]['before'])
                    samples[1]['after'] = copy.deepcopy(samples[0]['after'])
                elif kind == 'padding':
                    samples[0]['after']['monotonic_ns'] += int(1000e9)
                    samples[0]['after']['cores']['0']['busy'] += 1
                else:
                    value['preflight']['after']['monotonic_ns'] = 1
                self.assertFalse(analyze(value)['qualified'])

    def test_prior_failure_and_substituted_environment_cannot_qualify(self):
        mutations = [lambda r: r.update(failure={'type': 'RuntimeError', 'message': 'earlier query failed'}),
                     lambda r: r['sessions'][1]['services']['images'].update(antalya='different'),
                     lambda r: r['sessions'][1]['services']['limits'].update(cpus=4),
                     lambda r: r.pop('input_sha256'),
                     lambda r: r['source_sha256'].update({'qualify.py': 'wrong'}),
                     lambda r: r['sessions'][0].pop('control_ingestion'),
                     lambda r: r['sessions'][0]['cases']['numeric']['plans']['candidate'].update(executed_sql='different'),
                     lambda r: r['queries']['numeric']['candidate'].update(queries=['different'])]
        for mutate in mutations:
            with self.subTest(mutate=mutate):
                value = report()
                mutate(value)
                self.assertFalse(analyze(value)['qualified'])

    def test_an_earlier_query_result_is_required_even_when_the_last_is_correct(self):
        value = report()
        value['sessions'][0]['cases']['numeric']['samples'][0]['timings'][0]['result_sha256'] = 'wrong'
        self.assertFalse(analyze(value)['qualified'])


class Measurement(unittest.TestCase):
    def test_wrong_result_stops_the_arm(self):
        case = next(c for c in CASES if c.name == 'numeric')
        with patch('qualify.execute', return_value=(2, {'wall_ns': 1})), \
             patch('qualify.snapshot', return_value=counters()):
            with self.assertRaises(SemanticMismatch):
                arm(None, [], case, {'queries': ['q']}, 3, 2)

    def test_cpu_accounting_rejects_external_work_and_throttling(self):
        self.assertTrue(quality(counters(), counters(2, .5, .5))['acceptable'])
        self.assertFalse(quality(counters(), counters(2, 1.5, .5))['acceptable'])
        after = counters(2, .5, .5)
        after['containers']['engine']['cpu']['nr_throttled'] = 1
        self.assertFalse(quality(counters(), after)['acceptable'])


if __name__ == '__main__':
    unittest.main()
