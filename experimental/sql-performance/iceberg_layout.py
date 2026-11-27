"""Owned source preparation shared by layout probes and matched comparisons."""
import json
import re
import time
import common
from execution import admit
from iceberg_access import upload, inspect_manifest
from iceberg_tuning import fixture_ids
from storage_comparison import write_fixture, verify_manifest


def bind_fixture(client, document, table, collection):
    if any(not re.fullmatch(r'[a-z][a-z0-9_]{0,60}', name) for name in (table, collection)):
        raise ValueError('Unsafe owned fixture binding name')
    meta = document['metadata']
    snapshot = meta['current-snapshot-id']
    location, pointer = meta['location'], document['metadata-location']
    if type(snapshot) is not int or snapshot <= 0:
        raise ValueError('Invalid fixture snapshot')
    if not re.fullmatch(r's3://warehouse/[A-Za-z0-9_./-]+', location) or not pointer.startswith(location+'/metadata/'):
        raise ValueError('Unexpected owned metadata location')
    if '..' in location.split('/'):
        raise ValueError('Unsafe owned metadata root')
    relative = pointer[len(location)+1:]
    if not re.fullmatch(r'metadata/[A-Za-z0-9_.-]+', relative):
        raise ValueError('Unsafe metadata filename')
    options = {'iceberg_snapshot_id': str(snapshot)}
    client.raw('DROP TABLE IF EXISTS '+table+' SYNC')
    client.raw('DROP NAMED COLLECTION IF EXISTS '+collection)
    url = 'http://rustfs:9000/'+location.removeprefix('s3://')
    client.raw(f"CREATE NAMED COLLECTION {collection} AS url='{url}',access_key_id='rsigmaprobe',secret_access_key='rsigmaprobe-secret'")
    client.raw(f"CREATE TABLE {table} ENGINE=IcebergS3({collection},format='Parquet') SETTINGS iceberg_metadata_file_path='{relative}'", options)
    return options


def prepare_layout(ice, client, out, size, layout):
    started = time.perf_counter_ns()
    out.mkdir(parents=True, exist_ok=False)
    table = f'tune_{layout.name}_{size}'
    binding, collection = 'tune_'+layout.name, 'collection_'+layout.name
    paths, files = [], {}
    for part in range(min(size, layout.files)):
        path = out/f'{part}.parquet'
        target = f's3://warehouse/staging/{table}-{part}.parquet'
        ids = fixture_ids(size, part, layout)
        files[target] = write_fixture(path, ids, layout)
        upload(ice, path, target)
        path.unlink()
        paths.append(target)
    ice.import_files(paths, table)
    document = ice.observe('namespaces/logs/tables/'+table)
    meta = document['metadata']
    schema = next(s for s in meta['schemas'] if s['schema-id'] == meta['current-schema-id'])
    metrics = verify_manifest(schema, inspect_manifest(client, meta), files)
    options = bind_fixture(client, document, binding, collection)
    relation = 'default.'+binding
    columns = [row[:2] for row in client.rows('DESCRIBE TABLE '+relation, options)[0]]
    rows = client.rows('SELECT count(),uniqExact(id),min(id),max(id) FROM '+relation, options)[0]
    admit(rows, [[size, size, 0, size-1]])
    required = {'E': 'String', 'E_case': 'String', 'User': 'String', 'Value': 'Int64',
                'Optional': 'Nullable(String)', '@timestamp': "DateTime64(6, 'UTC')"}
    if any(dict(columns).get(name) != kind for name, kind in required.items()):
        raise ValueError('Observed schema differs from conversion contract')
    return {'rows': size, 'layout': layout.record(), 'files': files, 'manifest_metrics': metrics,
            'document': document, 'snapshot': meta['current-snapshot-id'], 'table': table,
            'binding': binding, 'collection': collection, 'schema': columns,
            'preparation_ns': time.perf_counter_ns()-started}


def source_controls(client, source, settings=None):
    """Full source identities for a selective clock and nonmatching window."""
    size, table = source['rows'], 'default.'+source['binding']
    options = dict(settings or {}, iceberg_snapshot_id=str(source['snapshot']))
    records = []
    for label, lower, upper, expected in (
        ('first_second', 100_000_000, 101_000_000, list(range(0, size, 8))),
        ('empty', 108_000_000, 109_000_000, []),
    ):
        sql = f'SELECT id FROM {table} WHERE `@timestamp`>=fromUnixTimestamp64Micro(toInt64({lower})) AND `@timestamp`<fromUnixTimestamp64Micro(toInt64({upper})) ORDER BY id'
        values, stats = client.rows(sql, options)
        admit([row[0] for row in values], expected)
        records.append({'case': label, 'rows': len(values), 'sql': sql, **stats})
    return records
