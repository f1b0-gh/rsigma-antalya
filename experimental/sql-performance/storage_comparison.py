"""Matched storage-tier inputs, conversion contracts and physical admission."""
import hashlib
import json
import subprocess
import time
import sys
import requests
import common
from common import CASES_BY_NAME
from cases import event
from conversion import detection_count_pipeline
from harness import Client
from iceberg_access import timestamp_metrics
from iceberg_combined import verify_metrics
from iceberg_runner import IcebergServices
from services import ES_IMAGE, ServiceError, command

WORKLOADS = {'contains': ('contains', 'exact'), 'count': ('count', 'exact'),
             'distinct_exact': ('distinct', 'exact'), 'distinct_hll': ('distinct', 'hll')}


class ComparisonServices(IcebergServices):
    """Owned 4 GiB/two-CPU query engines; Iceberg helpers own S3/catalogue."""
    def __init__(self, output):
        super().__init__(output)
        self.query_settings = {}
        self.last_query_id = None

    def ch_query(self, sql, rows=None):
        result, self.last_query_id = Client(self).raw(sql, self.query_settings, body=rows)
        return result

    def __enter__(self):
        super().__enter__()  # Parent handles its own startup failures.
        try:
            name = self.prefix+'-es'
            self.names.append(name)
            command(['docker', 'run', '-d', '--rm', '--name', name, '--network', self.prefix,
                     '--memory', '4g', '--memory-swap', '4g', '--cpus', '2',
                     '-e', 'discovery.type=single-node', '-e', 'xpack.security.enabled=false',
                     '-e', 'ES_JAVA_OPTS=-Xms2g -Xmx2g',
                     '-e', 'cluster.routing.allocation.disk.threshold_enabled=false', ES_IMAGE])
            info = json.loads(command(['docker', 'inspect', name]))[0]
            limits = {key: info['HostConfig'][key] for key in ('Memory', 'MemorySwap', 'NanoCpus')}
            if limits != {'Memory': 4*1024**3, 'MemorySwap': 4*1024**3, 'NanoCpus': 2_000_000_000}:
                raise ServiceError('Elasticsearch resource limits differ from comparison contract')
            self.es = 'http://'+info['NetworkSettings']['Networks'][self.prefix]['IPAddress']+':9200'
            deadline = time.monotonic()+120
            while True:
                try:
                    if self.session.get(self.es+'/', timeout=2).ok:
                        break
                except requests.RequestException:
                    pass
                if time.monotonic() >= deadline:
                    raise ServiceError('Elasticsearch readiness deadline')
                time.sleep(.5)
            self.metadata.update(elasticsearch_image=ES_IMAGE, elasticsearch=self.es_request('GET', '/'),
                                 es_heap_bytes=2*1024**3, es_memory_bytes=4*1024**3, es_cpus=2,
                                 es_observed_limits=limits)
            (self.output/'services.json').write_text(json.dumps(self.metadata, indent=2)+'\n')
            return self
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise


def compilation_request(case, database, table, mode):
    if mode not in ('exact', 'hll'):
        raise ValueError('Unsupported distinct contract')
    return {'rules': case.rule(), 'options': {'database': database, 'table': table,
            'distinct_mode': mode, 'event_id_field': 'id', 'timestamp_field': '@timestamp',
            'array_fields': 'Tags', 'as_of_unix_micros': str(case.as_of_micros)},
            'numeric_schema': {'Value': 'Int64'}, 'scalar_schema': {'E': 'String', 'E_case': 'String',
            'User': 'String', 'Value': 'Int64', 'Optional': 'Nullable(String)'},
            'format': 'default', 'warmups': 0, 'repeats': 1}


def compile_rsigma(binary, case, database, table, mode, *, direct_count=False):
    request = compilation_request(case, database, table, mode)
    if direct_count:
        request["pipelines"] = [detection_count_pipeline(case, "rsigma_ch")]
    result = subprocess.run([str(binary.resolve())], input=json.dumps(request), text=True,
                            capture_output=True, check=True, timeout=60)
    response = json.loads(result.stdout)
    queries = [sql for group in response['queries'] for sql in group['sql']]
    if not response['optimized'] or len(queries) != 1:
        raise ValueError('Expected one release-built RSigma query')
    if direct_count and any(group['warnings'] for group in response['queries']):
        raise ValueError('Unexpected warning in generated detection count')
    return {'queries': queries, 'settings': response['settings'], 'request': request,
            'result_shape': 'detection_count' if direct_count else 'rows',
            'warnings': [warning for group in response['queries'] for warning in group['warnings']]}


def reference_contract(workload, route):
    if route == 'pysigma_lucene':
        return workload == 'contains'
    if route == 'pysigma_esql':
        return workload != 'distinct_exact'
    return route == 'pysigma_ch'


def write_fixture(path, ids, layout=None):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from iceberg_tuning import Layout
    layout = Layout() if layout is None else layout
    source = [event(index) for index in ids]
    logical_hash = hashlib.sha256(''.join(json.dumps(row, sort_keys=True, separators=(',', ':'))+'\n' for row in source).encode()).hexdigest()
    for row in source:
        row['@timestamp'] = 100_000_000+row['id']%8*1_000_000
    fields = [('id', pa.int64()), ('@timestamp', pa.timestamp('us', tz='UTC')),
              ('E', pa.string()), ('E_case', pa.string()), ('User', pa.string()), ('Value', pa.int64()),
              ('Tags', pa.list_(pa.field('element', pa.string(), nullable=False))),
              ('Optional', pa.string()), ('Flag', pa.bool_())]
    schema = pa.schema([pa.field(name, kind, nullable=name == 'Optional') for name, kind in fields])
    pq.write_table(pa.Table.from_pylist(source, schema=schema), path,
                   row_group_size=layout.row_group_size, compression=layout.compression,
                   use_dictionary=layout.dictionary, data_page_size=layout.page_bytes,
                   write_page_index=True)
    meta = pq.read_metadata(path)
    if meta.num_rows != len(ids):
        raise ValueError('Parquet writer changed fixture size')
    stats = [meta.row_group(i).column(1).statistics for i in range(meta.num_row_groups)]
    if any(s is None or s.null_count != 0 or not s.has_min_max for s in stats):
        raise ValueError('Timestamp statistics missing')
    return {'rows': meta.num_rows, 'row_groups': meta.num_row_groups, 'bytes': path.stat().st_size,
            'writer': layout.record(),
            'page_indexes': [{'column': meta.row_group(0).column(i).path_in_schema,
                              'column_index': all(meta.row_group(g).column(i).has_column_index for g in range(meta.num_row_groups)),
                              'offset_index': all(meta.row_group(g).column(i).has_offset_index for g in range(meta.num_row_groups))}
                             for i in range(meta.num_columns)],
            'logical_sha256': logical_hash,
            'lower_micros': min(s.min_raw for s in stats), 'upper_micros': max(s.max_raw for s in stats),
            'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}


def verify_manifest(schema, entries, expected):
    # Reuse the strict timestamp decoder with only the fixture's logical name adapted.
    fields = [dict(field, name='ts') for field in schema['fields'] if field['name'] == '@timestamp']
    metrics = timestamp_metrics({'fields': fields}, entries, 100_000_000, 108_000_000-1)
    verify_metrics(metrics, expected)
    return metrics


def verify_counters(counters, samples):
    if counters.get('status') != 'available':
        raise ValueError('Query counters unavailable')
    rows = {r[0]: r for r in counters.get('rows', [])}
    for sample in samples:
        row = rows.get(sample['query_id'])
        if row is None or len(row) != 6 or not isinstance(row[5], dict):
            raise ValueError('Measured query counter missing')
        events, tier = row[5], sample['tier']
        if tier == 'hot':
            if events.get('SelectedMarks', 0) <= 0 or sample['snapshot'] is not None:
                raise ValueError('Hot route did not read MergeTree')
        elif tier in ('catalogue', 'pin'):
            if type(sample['snapshot']) is not int or sample['snapshot'] <= 0:
                raise ValueError('Iceberg query lost its snapshot')
            if any(events.get(key, 0) <= 0 for key in ('EngineFileLikeReadFiles', 'ParquetReadRowGroups', 'S3ReadRequestsCount')):
                raise ValueError('Iceberg physical work missing')
            if events.get('DataLakeRestCatalogGetTableMetadata', 0) != (1 if tier == 'catalogue' else 0):
                raise ValueError('Unexpected engine catalogue work')
        else:
            raise ValueError('Unknown storage tier')
