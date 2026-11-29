"""Isolated native-writer Bloom diagnostic; not the matched Sigma workload."""
import statistics
import time
import json
from conversion import error_record
from execution import admit
from harness import Query, EngineError
from iceberg_access import s3
from iceberg_layout import bind_fixture


def matching_id(size, key):
    if size not in (8192, 1000000) or type(key) is not int or not 0 <= key < 2*size:
        raise ValueError('Bloom fixture outside bounded domain')
    return [] if key % 2 else [[(key//2*pow(8191, -1, size)) % size]]


def predicate(key, kind):
    if type(key) is not int or not 0 <= key < 2_000_000:
        raise ValueError('Bloom predicate outside fixture domain')
    if kind == 'key':
        return f'key={key}'
    if kind == 'typed_key':
        return f'key=toInt64({key})'
    if kind == 'token':
        return f"token='{key:08d}'"
    raise ValueError('Unsupported Bloom predicate')


def measure_bloom(ice, client, size, warmups, repeats):
    sources, measurements = {}, {}
    for enabled in (False, True):
        name = 'bloom_on' if enabled else 'bloom_absent'
        location = f's3://warehouse/staging/{name}.parquet'
        settings = {'output_format_parquet_write_bloom_filter': str(int(enabled)),
                    'output_format_parquet_row_group_size': str(max(512, size//16)),
                    'output_format_parquet_compression_method': 'zstd',
                    'output_format_parquet_write_page_index': '1'}
        sql = (f"INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/{name}.parquet',"
               "'rsigmaprobe','rsigmaprobe-secret','Parquet') "
               f"SELECT toInt64(number) AS id,toInt64(((number*8191)%{size})*2) AS key,"
               "leftPad(toString(key),8,'0') AS token,"
               f"fromUnixTimestamp64Micro(toInt64(100000000)) AS ts FROM numbers({size})")
        start = time.perf_counter_ns()
        client.raw(sql, settings)
        ice.import_files([location], name)
        document = ice.observe('namespaces/logs/tables/'+name)
        options = bind_fixture(client, document, name, name+'_collection')
        rows, _ = client.rows(f'SELECT count(),uniqExact(id),uniqExact(key),min(key),max(key) FROM {name}', options)
        admit(rows, [[size, size, size, 0, 2*(size-1)]])
        # An invertible permutation spreads even keys across every row group.
        # Odd 43 is within min/max but absent; even 42 has exactly one identity.
        rows, _ = client.rows(f'SELECT countIf(key!=toInt64(((id*8191)%{size})*2)) FROM {name}', options)
        admit(rows, [[0]])
        rows, _ = client.rows(f"SELECT countIf(token!=leftPad(toString(key),8,'0')) FROM {name}", options)
        admit(rows, [[0]])
        sources[name] = {'document': document, 'settings': settings,
                         'snapshot': int(options['iceberg_snapshot_id']),
                         'preparation_ns': time.perf_counter_ns()-start}
        try:
            raw, _ = client.raw('SELECT * FROM '+s3(location, 'ParquetMetadata')+' FORMAT JSON')
            footer = json.loads(raw)['data'][0]
            sources[name]['footer'] = footer
            sizes = [column['bloom_filter_bytes'] for group in footer['row_groups']
                     for column in group['columns'] if column['name'] in ('key', 'token')]
            sources[name]['predicate_bloom_bytes'] = sizes
            sources[name]['bloom_verified'] = bool(sizes) and all(value > 0 if enabled else value == 0 for value in sizes)
        except (EngineError, KeyError, TypeError) as error:
            sources[name]['bloom_verified'] = False
            sources[name]['footer_unavailable'] = error_record(error)
    for kind, key in ((kind, key) for kind in ('key', 'typed_key', 'token') for key in (42, 43)):
        record = {'expected': matching_id(size, key), 'samples': []}
        measurements[kind+'/'+str(key)] = record
        variants = {'absent': ('bloom_absent', '1'), 'off': ('bloom_on', '0'), 'on': ('bloom_on', '1'),
                    'parquet_off': ('bloom_on', '0'), 'parquet_on': ('bloom_on', '1')}
        names = list(variants)
        for iteration in range(warmups+repeats):
            shift = iteration % len(names)
            for variant in names[shift:]+names[:shift]:
                table, enabled = variants[variant]
                relation = s3(f's3://warehouse/staging/{table}.parquet', 'Parquet') if variant.startswith('parquet_') else table
                sql = 'SELECT id FROM '+relation+' WHERE '+predicate(key, kind)
                settings = {'input_format_parquet_bloom_filter_push_down': enabled,
                            'input_format_parquet_page_filter_push_down': '0'}
                if not variant.startswith('parquet_'):
                    settings['iceberg_snapshot_id'] = str(sources[table]['snapshot'])
                actual, sample = client.execute(Query(sql, settings))
                admit(actual, record['expected'])
                sample.update(variant=variant, warmup=iteration < warmups, iteration=iteration,
                              query_id=sample['engine']['query_id'], sql=sql+' FORMAT JSON', settings=settings)
                record['samples'].append(sample)
        record['medians_ms'] = {variant: statistics.median(s['wall_ns']/1e6 for s in record['samples']
            if s['variant'] == variant and not s['warmup']) for variant in variants}
    return sources, measurements
