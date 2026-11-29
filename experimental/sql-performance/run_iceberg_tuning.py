#!/usr/bin/env python3
"""Measure remaining physical-layout and reader costs against exact oracles."""
import argparse
from functools import lru_cache
import hashlib
import importlib.metadata
import json
import math
from pathlib import Path
import statistics
import common
from cases import event, expected
from conversion import error_record
from execution import execute, admit
from harness import Client, Query, EngineError, failure_details
from iceberg import Iceberg
from iceberg_access import upload
from iceberg_layout import prepare_layout, source_controls, bind_fixture
from iceberg_runner import IcebergServices, require_counters
from iceberg_tuning import LAYOUTS, reader_settings
from iceberg_bloom import measure_bloom
from run_storage_comparison import normalize_rows, host_state, snapshot_dependencies
from run_iceberg_runner import save
from source_evidence import snapshot as snapshot_sources
from storage_comparison import WORKLOADS, CASES_BY_NAME, compile_rsigma, write_fixture


class TuningServices(IcebergServices):
    def __init__(self, output):
        super().__init__(output)
        self.query_settings = {}
        self.last_query_id = None

    def ch_query(self, sql, rows=None):
        self.last_sql = sql
        result, self.last_query_id = Client(self).raw(sql, self.query_settings, body=rows)
        return result

    def _server_mounts(self):
        path = self.output/'cache.xml'
        path.write_text('<clickhouse><filesystem_caches><tuning><path>/var/lib/clickhouse/tuning-cache/</path><max_size>268435456</max_size><max_elements>10000</max_elements></tuning></filesystem_caches></clickhouse>\n')
        return ['--volume', str(path.resolve())+':/etc/clickhouse-server/config.d/tuning-cache.xml:ro']


READER_PROFILES = {
    'default': {},
    'prewhere_off': {'optimize_move_to_prewhere': '0'},
    'blocks256k': {'input_format_parquet_max_block_size': '262144'},
    'blocks1m': {'input_format_parquet_max_block_size': '1048576'},
    'seek64k': {'remote_read_min_bytes_for_seek': '65536'},
    'seek0': {'remote_read_min_bytes_for_seek': '0'},
    'no_prefetch': {'remote_filesystem_read_prefetch': '0'},
    'direct_read': {'remote_filesystem_read_method': 'read'},
    'footer64k': {'input_format_parquet_footer_read_size': '65536'},
    'footer8k': {'input_format_parquet_footer_read_size': '8192'},
    'parse1': {'max_parsing_threads': '1'},
    'prefetch16m': {'input_format_parquet_memory_low_watermark': str(16*1024*1024)},
    'reader_budget256m': {'input_format_parquet_memory_high_watermark': str(256*1024*1024)},
    'offset_off': {'input_format_parquet_use_offset_index': '0'},
    'pages_off_control': {'input_format_parquet_page_filter_push_down': '0'},
    'bloom_off_control': {'input_format_parquet_bloom_filter_push_down': '0'},
}


def compiled_queries(binary, source, *, direct_count=True):
    queries = {}
    for name, (case_name, mode) in WORKLOADS.items():
        case = CASES_BY_NAME[case_name]
        query = compile_rsigma(binary, case, 'default', source['binding'], mode)
        if direct_count and case.kind == 'detection':
            query['count_query'] = compile_rsigma(binary, case, 'default', source['binding'], mode, direct_count=True)
        queries[name] = query
    return queries


@lru_cache(maxsize=16)
def output_oracle(workload, size):
    return expected(CASES_BY_NAME[WORKLOADS[workload][0]], size)


def timing(services, workload, compiled, source, options, identities=False):
    services.query_settings = dict(options, iceberg_snapshot_id=str(source['snapshot']))
    case = CASES_BY_NAME[WORKLOADS[workload][0]]
    query = compiled if identities else compiled.get('count_query', compiled)
    actual, sample = execute(services, case, 'rsigma_ch', query, identities)
    sample.update(query_id=services.last_query_id, snapshot=source['snapshot'],
                  settings=services.query_settings, sql=services.last_sql)
    return actual, sample


def qualify(services, client, source, queries, settings=None, cold_cache=False):
    settings = settings or {}
    options = dict(settings, iceberg_snapshot_id=str(source['snapshot']))
    raw, _ = client.raw('SELECT * FROM default.'+source['binding']+' WHERE id<8 ORDER BY id FORMAT JSON', options)
    admit(normalize_rows(json.loads(raw)['data']), normalize_rows([event(i) for i in range(8)]))
    if cold_cache:
        client.raw('SYSTEM DROP FILESYSTEM CACHE')
    actual, sample = timing(services, 'contains', queries['contains'], source, settings, True)
    ids = set(CASES_BY_NAME['contains'].ids)
    admit(actual, [i for i in range(source['rows']) if i % 8 in ids])
    return {'identity_rows': len(actual), 'identity_sample': sample,
            'source_controls': source_controls(client, source, settings)}


def measure_group(services, variants, size, warmups, repeats, progress):
    result = {}
    for workload, (case_name, _) in WORKLOADS.items():
        oracle = output_oracle(workload, size)
        record = {'expected': oracle, 'samples': []}
        result[workload] = record
        names = list(variants)
        for iteration in range(warmups+repeats):
            shift = iteration % len(names)
            for name in names[shift:]+names[:shift]:
                source, queries, settings = variants[name]
                before = host_state()
                try:
                    actual, sample = timing(services, workload, queries[workload], source, settings)
                    admit(actual, oracle)
                except Exception as error:
                    error.measurement_failure = {'phase': progress, 'variant': name,
                        'workload': workload, 'iteration': iteration, 'partial': result}
                    raise
                sample.update(variant=name, warmup=iteration < warmups,
                              iteration=iteration, host_before=before, host_after=host_state())
                record['samples'].append(sample)
        record['medians_ms'] = {name: statistics.median(s['wall_ns']/1e6 for s in record['samples']
                                                       if s['variant'] == name and not s['warmup']) for name in names}
        print(progress, workload, {n: round(v, 2) for n, v in record['medians_ms'].items()}, flush=True)
    return result


def verify_cache(counters, cold, measured):
    events = {row[0]: row[5] for row in counters['rows']}
    for sample in cold.values():
        observed = events[sample['query_id']]
        if observed.get('CachedReadBufferReadFromSourceBytes', 0) <= 0 or observed.get('CachedReadBufferReadFromCacheBytes', 0):
            raise ValueError('Cold cache must fill from source without cached bytes')
    for case in measured.values():
        for sample in case['samples']:
            observed = events[sample['query_id']]
            cached = observed.get('CachedReadBufferReadFromCacheBytes', 0)
            if sample['variant'] == 'warm':
                if cached <= 0 or observed.get('CachedReadBufferReadFromSourceBytes', 0):
                    raise ValueError('Warm cache must serve bytes without source fills')
            elif cached or observed.get('CachedReadBufferReadFromSourceBytes', 0):
                raise ValueError('Disabled cache must bypass cached read buffers')


def measured_plans(client, phases):
    result = {}
    for phase, measured in phases.items():
        for workload, case in measured.items():
            for sample in case['samples']:
                key = phase+'/'+workload+'/'+sample['variant']
                if key not in result:
                    # Explain the exact projection/order/settings used by execution.py.
                    sql = sample['sql'].removesuffix(' FORMAT JSON')
                    result[key] = client.plans(Query(sql, sample['settings']))
    return result


def selective_pages(client, sources, warmups, repeats):
    """Reader diagnostic only: equality inside surviving file/group bounds."""
    result = {}
    for name, source in sources.items():
        sql = 'SELECT id FROM default.'+source['binding']+' WHERE id='+str(source['rows']-1)
        variants = {'default': {}, 'pages_off': {'input_format_parquet_page_filter_push_down': '0'},
                    'offset_off': {'input_format_parquet_use_offset_index': '0'}}
        record = {'sql': sql, 'samples': [], 'expected': [[source['rows']-1]]}
        result[name] = record
        names = list(variants)
        for iteration in range(warmups+repeats):
            shift = iteration % len(names)
            for variant in names[shift:]+names[:shift]:
                settings = dict(variants[variant], iceberg_snapshot_id=str(source['snapshot']))
                actual, sample = client.execute(Query(sql, settings))
                admit(actual, record['expected'])
                sample.update(variant=variant, warmup=iteration < warmups,
                              iteration=iteration, query_id=sample['engine']['query_id'],
                              sql=sql+' FORMAT JSON', settings=settings)
                record['samples'].append(sample)
        record['medians_ms'] = {variant: statistics.median(s['wall_ns']/1e6 for s in record['samples']
            if s['variant'] == variant and not s['warmup']) for variant in variants}
    return result


def best_profile(measured, baseline, candidates):
    ratios = {name: math.prod(case['medians_ms'][name]/case['medians_ms'][baseline]
                              for case in measured.values())**(1/len(measured)) for name in candidates}
    return min(ratios, key=ratios.get), ratios


def snapshot_control(ice, client, source, output, cache=False):
    path = output/'late.parquet'
    target = f"s3://warehouse/staging/{source['table']}-late.parquet"
    write_fixture(path, [source['rows']])
    upload(ice, path, target)
    path.unlink()
    ice.import_files([target], source['table'])
    document = ice.observe('namespaces/logs/tables/'+source['table'])
    options = bind_fixture(client, document, 'new_snapshot', 'new_snapshot_collection')
    cache_options = {'enable_filesystem_cache': '1', 'filesystem_cache_name': 'tuning'} if cache else {}
    records = []
    for table, snapshot, expected_count in ((source['binding'], source['snapshot'], source['rows']),
                                           ('new_snapshot', int(options['iceberg_snapshot_id']), source['rows']+1),
                                           (source['binding'], source['snapshot'], source['rows'])):
        rows, stats = client.rows('SELECT count(),uniqExact(id) FROM default.'+table,
                                 dict(cache_options, iceberg_snapshot_id=str(snapshot)))
        admit(rows, [[expected_count, expected_count]])
        records.append({'table': table, 'snapshot': snapshot, 'count': expected_count, **stats})
    return records


def run(args):
    selected = reader_settings(dict(item.split('=', 1) for item in args.reader_setting))
    args.output.mkdir(parents=True, exist_ok=False)
    report = {'complete': False, 'rows': args.rows, 'source_hashes': snapshot_sources(args.output),
              'dependency_hashes': snapshot_dependencies(args.output),
              'packages': {name: importlib.metadata.version(name) for name in ('pysigma', 'pyarrow')},
              'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(),
              'direct_count': args.direct_count,
              'frozen_finalist': args.finalist, 'frozen_reader_settings': selected, 'sessions': []}
    try:
        for index in range(args.sessions):
            out = args.output/str(index)
            out.mkdir()
            record = {'complete': False, 'host_start': host_state(), 'sources': {}, 'queries': {}, 'controls': {}, 'reader_refusals': {}}
            report['sessions'].append(record)
            with TuningServices(out) as services:
                record['services'] = services.metadata
                client = Client(services)
                settings = client.rows('SELECT name,value,description FROM system.settings ORDER BY name')[0]
                record['engine_settings'] = settings
                available = {row[0]: row for row in settings}
                with Iceberg(services, client, out) as ice:
                    variants = {}
                    for name in args.layouts:
                        print(index, 'preparing', name, args.rows, flush=True)
                        source = prepare_layout(ice, client, out/name, args.rows, LAYOUTS[name])
                        queries = compiled_queries(args.binary, source, direct_count=args.direct_count)
                        record['sources'][name], record['queries'][name] = source, queries
                        if variants:
                            admit(source['schema'], next(iter(variants.values()))[0]['schema'])
                        record['controls'][name] = qualify(services, client, source, queries)
                        variants[name] = (source, queries, {})
                        save(out/'report.json', record)
                    record['layouts'] = measure_group(services, variants, args.rows, args.warmups, args.samples, f'{index} layouts')
                    winner, scores = best_profile(record['layouts'], args.layouts[0], args.layouts)
                    record['layout_ranking'] = {'winner': winner, 'relative_geometric_mean': scores}
                    print(index, 'layout winner', winner, flush=True)
                    source, queries, _ = variants[winner]
                    save(out/'report.json', record)
                    if args.finalist:
                        finalist_source, finalist_queries, _ = variants[args.finalist]
                        record['controls']['finalist'] = qualify(services, client, finalist_source, finalist_queries, selected)
                        record['finalists'] = measure_group(services, {
                            'baseline': variants['baseline'],
                            'layout_only': (finalist_source, finalist_queries, {}),
                            'finalist': (finalist_source, finalist_queries, selected)},
                            args.rows, args.warmups, args.samples, f'{index} finalists')
                        source, queries = finalist_source, finalist_queries
                        save(out/'report.json', record)
                    reader_variants = {}
                    if args.readers:
                        for name in args.reader_profiles:
                            config = READER_PROFILES[name]
                            config = reader_settings(config)
                            missing = [key for key in config if key not in available or 'obsolete' in available[key][2].lower()]
                            if missing:
                                record['reader_refusals'][name] = {'reason': 'missing_or_obsolete', 'settings': missing}
                                continue
                            if config and all(available[key][1] == value for key, value in config.items()):
                                record['reader_refusals'][name] = {'reason': 'already_default', 'settings': config}
                                continue
                            try:
                                record['controls']['reader/'+name] = qualify(services, client, source, queries, config)
                                for workload, (case, _) in WORKLOADS.items():
                                    actual, _ = timing(services, workload, queries[workload], source, config)
                                    admit(actual, output_oracle(workload, args.rows))
                            except EngineError as error:
                                record['reader_refusals'][name] = {'reason': 'engine_refusal', 'causes': error_record(error)}
                            else:
                                reader_variants[name] = (source, queries, config)
                        record['readers'] = measure_group(services, reader_variants, args.rows, args.warmups, args.samples, f'{index} readers')
                        candidates = [name for name in reader_variants if not name.endswith('_control')]
                        reader, scores = best_profile(record['readers'], 'default', candidates)
                        record['reader_ranking'] = {'winner': reader, 'relative_geometric_mean': scores}
                        print(index, 'reader winner', reader, flush=True)
                        save(out/'report.json', record)
                    if args.cache:
                        config = {'enable_filesystem_cache': '1', 'filesystem_cache_name': 'tuning'}
                        client.raw('SYSTEM DROP FILESYSTEM CACHE')
                        record['controls']['cache/cold'] = qualify(services, client, source, queries, config, cold_cache=True)
                        record['controls']['cache/warm'] = qualify(services, client, source, queries, config)
                        record['cache_cold'] = {}
                        for workload, (case, _) in WORKLOADS.items():
                            client.raw('SYSTEM DROP FILESYSTEM CACHE')
                            actual, sample = timing(services, workload, queries[workload], source, config)
                            admit(actual, output_oracle(workload, args.rows))
                            record['cache_cold'][workload] = sample
                        record['cache'] = measure_group(services, {'off': (source, queries, {}), 'warm': (source, queries, config)}, args.rows, args.warmups, args.samples, f'{index} cache')
                    record['snapshot_controls'] = snapshot_control(ice, client, source, out, args.cache)
                    if args.selective:
                        print(index, 'selective page controls', flush=True)
                        record['selective_pages'] = selective_pages(client, record['sources'], args.warmups, args.samples)
                    if args.bloom:
                        print(index, 'native Bloom controls', flush=True)
                        record['bloom_sources'], record['bloom'] = measure_bloom(ice, client, args.rows, args.warmups, args.samples)
                    record['plans'] = measured_plans(client, {phase: record[phase]
                        for phase in ('layouts', 'finalists', 'readers', 'cache', 'selective_pages', 'bloom') if phase in record})
                    record['counters'] = client.counters()
                    samples = [sample for phase in ('layouts', 'finalists', 'readers', 'cache', 'selective_pages', 'bloom') if phase in record
                               for case in record[phase].values() for sample in case['samples']]
                    samples.extend(record.get('cache_cold', {}).values())
                    ids = [sample['query_id'] for sample in samples]
                    require_counters(record['counters'], ids)
                    if args.cache:
                        verify_cache(record['counters'], record['cache_cold'], record['cache'])
                    record['host_end'] = host_state()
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
    parser.add_argument('--rows', type=int, choices=(8192, 1000000), default=1000000)
    parser.add_argument('--layouts', nargs='+', choices=tuple(LAYOUTS), default=list(LAYOUTS))
    parser.add_argument('--sessions', type=int, choices=(1, 2), default=1)
    parser.add_argument('--samples', type=int, choices=range(1, 8), default=3)
    parser.add_argument('--warmups', type=int, choices=(1, 2), default=2)
    parser.add_argument('--readers', action='store_true')
    parser.add_argument('--reader-profiles', nargs='+', choices=tuple(READER_PROFILES), default=list(READER_PROFILES))
    parser.add_argument('--cache', action='store_true')
    parser.add_argument('--selective', action='store_true', help='Qualify page/offset controls with selective ID equality')
    parser.add_argument('--bloom', action='store_true', help='Separate native-writer Bloom presence/absence and reader controls')
    parser.add_argument('--finalist', choices=tuple(LAYOUTS))
    parser.add_argument('--direct-count', action=argparse.BooleanOptionalAction, default=True,
                        help='Generate scalar RSigma detection counts (use --no-direct-count for the wrapped-row baseline)')
    parser.add_argument('--reader-setting', action='append', default=[], metavar='NAME=VALUE')
    args = parser.parse_args()
    if args.reader_setting and not args.finalist:
        parser.error('--reader-setting requires a frozen --finalist')
    if args.readers and 'default' not in args.reader_profiles:
        parser.error('--reader-profiles must include default')
    if args.finalist and ('baseline' not in args.layouts or args.finalist not in args.layouts):
        parser.error('--layouts must include baseline and the frozen finalist')
    run(args)
