#!/usr/bin/env python3
"""Add owned RustFS/REST Iceberg services to the bundled Antalya bearer fixture.

From the runner directory, run as a child of
../local/rsigma-dependencies/antalya-rs/scripts/fixture.py. On cleanup, remove
the owned services and disconnect the borrowed Antalya container.
All data and credentials are disposable synthetic fixtures.
"""
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.request

S3_IMAGE = 'rustfs/rustfs@sha256:ed9210d6411d77ffceb70d94b964a3cb7d225983368bc25bebe01e995293dcc2'
CATALOG_IMAGE = 'altinity/ice-rest-catalog@sha256:84c3a93979b4a9da952fb45f4fb82ce0d8b7e2d9cd337c2eb373f64baaf61293'
ICE_IMAGE = 'altinity/ice@sha256:079385f50e6a7b7c9dfa2a40e07867778f10dc787276dc394a809f9a1626b8f1'


def command(args, *, sql=None, timeout=120, check=True):
    result = subprocess.run(args, input=sql, text=True, capture_output=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f'Fixture command failed: {args[:3]}: {result.stderr}')
    return result


def native_fixture(query, ice, observe):
    root = Path(__file__).resolve().parents[2]
    encoded = command(['cargo', 'run', '--locked', '--manifest-path',
                       str(root / 'rsigma-data/Cargo.toml'), '--', 'native',
                       str(root / 'rsigma-data/examples/native-contract.json'),
                       str(root / 'rsigma-data/examples/native-events.jsonl')])
    rows = [json.loads(line) for line in encoded.stdout.splitlines()]
    if len(rows) != 3:
        raise RuntimeError('Expected three native envelope fixture rows')
    for index, row in enumerate(rows):
        row.update(event_id=str(index), ts=(index + 1) * 1_000_000, tenant='a')
    query("CREATE TABLE rsigma_ice_fixture.native_raw(event_id String,ts DateTime64(6,'UTC'),tenant String,payload JSON) ENGINE=MergeTree ORDER BY event_id; INSERT INTO rsigma_ice_fixture.native_raw FORMAT JSONEachRow\n"
          + '\n'.join(json.dumps(row) for row in rows) + '\n')
    query("CREATE TABLE rsigma_ice_fixture.native_hot AS rsigma_ice_fixture.native_raw; INSERT INTO rsigma_ice_fixture.native_hot SELECT * FROM rsigma_ice_fixture.native_raw WHERE event_id='0'")
    hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='native_hot'")
    # Iceberg exposes this envelope as String. Export UTF8 Parquet directly:
    # encoded integer words and prefixed strings survive native serialization.
    # This also avoids the pinned importer's JSON-logical-type footer-metrics bug.
    query("INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/native.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT event_id,ts,tenant,toJSONString(payload) AS payload FROM rsigma_ice_fixture.native_raw SETTINGS output_format_json_quote_64bit_integers=0")
    ice('s3://warehouse/staging/native.parquet', create=True, table='logs.native')
    initial = observe('namespaces/logs/tables/native')
    query("INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/native-append.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT '3' AS event_id,fromUnixTimestamp64Micro(4000000) AS ts,tenant,toJSONString(payload) AS payload FROM rsigma_ice_fixture.native_raw AS raw WHERE raw.event_id='0' SETTINGS output_format_json_quote_64bit_integers=0")
    ice('s3://warehouse/staging/native-append.parquet', table='logs.native')
    result = {'initial': initial, 'current': observe('namespaces/logs/tables/native'), 'hot_uuid': hot_uuid}
    if os.environ.get('RSIGMA_ICEBERG_MAPPING') == '1':
        query("CREATE TABLE rsigma_ice_fixture.native_mapped_hot ENGINE=MergeTree ORDER BY hot_id AS SELECT event_id AS hot_id,ts AS hot_ts,tenant AS hot_tenant,payload AS hot_payload FROM rsigma_ice_fixture.native_hot")
        mapped_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='native_mapped_hot'")
        query("INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/native-mapped.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT event_id AS cold_id,ts AS cold_ts,tenant AS cold_tenant,toJSONString(payload) AS cold_payload FROM rsigma_ice_fixture.native_raw SETTINGS output_format_json_quote_64bit_integers=0")
        ice('s3://warehouse/staging/native-mapped.parquet', create=True, table='logs.native_mapped')
        mapped_initial = observe('namespaces/logs/tables/native_mapped')
        query("INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/native-mapped-append.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT '3' AS cold_id,fromUnixTimestamp64Micro(4000000) AS cold_ts,tenant AS cold_tenant,toJSONString(payload) AS cold_payload FROM rsigma_ice_fixture.native_raw AS raw WHERE raw.event_id='0' SETTINGS output_format_json_quote_64bit_integers=0")
        ice('s3://warehouse/staging/native-mapped-append.parquet', table='logs.native_mapped')
        result['mapped'] = {'initial': mapped_initial, 'current': observe('namespaces/logs/tables/native_mapped'), 'hot_uuid': mapped_uuid}
    return result


def main():
    ch = os.environ['ANTALYA_TEST_CONTAINER']
    if not ch.startswith('antalya-rs-') or not all(c.isalnum() or c == '-' for c in ch):
        raise RuntimeError('Expected owned Antalya bearer fixture')
    parent = Path('/tmp/rsigma-antalya-runner/fixtures')
    parent.mkdir(parents=True, exist_ok=True)
    if parent.is_symlink() or parent.stat().st_uid != os.getuid():
        raise RuntimeError('Unsafe project fixture directory')
    work = Path(tempfile.mkdtemp(prefix='iceberg-', dir=parent))
    network = 'rsigma-ice-' + secrets.token_hex(6)
    s3, catalog, loader = (network + suffix for suffix in ('-s3', '-catalog', '-loader'))
    catalog_config = work / 'catalog.yaml'
    cli_config = work / 'cli.yaml'
    s3_config = '''s3:
  endpoint: http://rustfs:9000
  pathStyleAccess: true
  accessKeyID: rsigmaprobe
  secretAccessKey: rsigmaprobe-secret
  region: us-east-1
'''
    catalog_config.write_text('uri: jdbc:sqlite:file:/tmp/catalog.sqlite?journal_mode=WAL&synchronous=OFF\nwarehouse: s3://warehouse\n' + s3_config + 'bearerTokens:\n  - value: rsigma-fixture-token\n')
    cli_config.write_text('uri: http://ice-rest-catalog:5000\nbearerToken: rsigma-fixture-token\n' + s3_config)

    def query(sql):
        return command(['docker', 'exec', '-i', ch, 'clickhouse-client', '--max_threads', '1', '--multiquery'], sql=sql).stdout.strip()

    def address(container):
        return command(['docker', 'inspect', container, '--format', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}']).stdout.strip()

    def observe(path):
        request = urllib.request.Request(f'http://{address(catalog)}:5000/v1/{path}', headers={'Authorization': 'Bearer rsigma-fixture-token'})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=5) as response:
            content = response.read(262145)
            if len(content) > 262144:
                raise RuntimeError('Catalog fixture response exceeded bound')
            return json.loads(content)

    def ice(*paths, create=False, table='logs.events_cold'):
        return command(['docker', 'run', '--rm', '--name', loader, '--network', network,
                        '--memory', '384m', '--memory-swap', '384m', '--cpus', '1',
                        '-e', 'JAVA_TOOL_OPTIONS=-Xmx192m -XX:ActiveProcessorCount=2',
                        '-e', 'AWS_REGION=us-east-1', '-e', 'AWS_ACCESS_KEY_ID=rsigmaprobe',
                        '-e', 'AWS_SECRET_ACCESS_KEY=rsigmaprobe-secret',
                        '-e', f'AWS_ENDPOINT_URL_S3=http://{address(s3)}:9000',
                        '-v', f'{cli_config}:/etc/ice/cli.yaml:ro', ICE_IMAGE,
                        '--config', '/etc/ice/cli.yaml', 'insert', table,
                        *(['-p'] if create else []), '--force-no-copy', *paths], timeout=180)

    connected = False
    try:
        command(['docker', 'network', 'create', network])
        command(['docker', 'network', 'connect', '--alias', 'antalya', network, ch])
        connected = True
        command(['docker', 'run', '-d', '--name', s3, '--network', network, '--network-alias', 'rustfs',
                 '--memory', '512m', '--memory-swap', '512m', '--cpus', '1',
                 '-e', 'RUSTFS_ACCESS_KEY=rsigmaprobe', '-e', 'RUSTFS_SECRET_KEY=rsigmaprobe-secret',
                 '-e', 'RUSTFS_CONSOLE_ENABLE=false', S3_IMAGE])
        for _ in range(60):
            result = command(['curl', '-fsS', '--max-time', '3', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                              '--user', 'rsigmaprobe:rsigmaprobe-secret', '-X', 'PUT', f'http://{address(s3)}:9000/warehouse'], check=False)
            if result.returncode == 0:
                break
            time.sleep(1)
        else:
            raise RuntimeError('RustFS bucket did not become ready')
        command(['docker', 'run', '-d', '--name', catalog, '--network', network, '--network-alias', 'ice-rest-catalog',
                 '--memory', '384m', '--memory-swap', '384m', '--cpus', '1',
                 '-e', 'JAVA_TOOL_OPTIONS=-Xmx160m -XX:ActiveProcessorCount=2',
                 '-v', f'{catalog_config}:/etc/ice/ice-rest-catalog.yaml:ro', CATALOG_IMAGE])
        for _ in range(60):
            try:
                observe('config')
                break
            except (OSError, ValueError):
                time.sleep(1)
        else:
            raise RuntimeError('REST catalog did not become ready')
        query('''CREATE DATABASE rsigma_ice_fixture;
CREATE TABLE rsigma_ice_fixture.hot (event_id UUID,ts DateTime64(6,'UTC'),host_group LowCardinality(String),E String,n Int64,arr Array(String)) ENGINE=MergeTree ORDER BY (ts,event_id);
INSERT INTO rsigma_ice_fixture.hot VALUES
('00000000-0000-0000-0000-000000000001','2026-11-10 12:00:00.100000','dmz','a',1,['x']),
('00000000-0000-0000-0000-000000000002','2026-11-10 12:00:00.900000','dmz','a',2,['y']);
CREATE TABLE rsigma_ice_fixture.cold_input AS rsigma_ice_fixture.hot;
CREATE TABLE rsigma_ice_fixture.hot_after_migration AS rsigma_ice_fixture.hot;
INSERT INTO rsigma_ice_fixture.cold_input VALUES
('00000000-0000-0000-0000-000000000001','2026-11-10 12:00:00.100000','dmz','a',1,['x']),
('00000000-0000-0000-0000-000000000003','2026-11-10 12:00:00.500000','dmz','a',3,[]),
('00000000-0000-0000-0000-000000000010','2026-11-10 12:00:00.500000','other','a',10,[]);''')
        export = "SELECT toString(event_id) AS event_id,ts,toString(host_group) AS host_group,E,n,arr FROM rsigma_ice_fixture.cold_input"
        # Extra identical physical copies exercise swarm distribution and the
        # existing pre-correlation event deduplication without changing results.
        copies = 32 if os.environ.get('RSIGMA_ICEBERG_MULTIFILE') == '1' else 1
        paths = []
        for index in range(copies):
            path = f'warehouse/staging/initial-{index}.parquet'
            query(f"INSERT INTO FUNCTION s3('http://rustfs:9000/{path}','rsigmaprobe','rsigmaprobe-secret','Parquet') " + export)
            paths.append('s3://' + path)
        ice(*paths, create=True)
        initial = observe('namespaces/logs/tables/events_cold')
        query("INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/append.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT '00000000-0000-0000-0000-000000000004' AS event_id,toDateTime64('2026-11-10 12:00:00.700000',6,'UTC') AS ts,'dmz' AS host_group,'a' AS E,toInt64(4) AS n,CAST([], 'Array(String)') AS arr UNION ALL SELECT toString(event_id),ts,toString(host_group),E,n,arr FROM rsigma_ice_fixture.hot WHERE n=2")
        ice('s3://warehouse/staging/append.parquet')
        current = observe('namespaces/logs/tables/events_cold')
        benchmark = None
        if 'RSIGMA_CORRELATION_BENCH_ROWS' in os.environ:
            rows = int(os.environ['RSIGMA_CORRELATION_BENCH_ROWS'])
            if not 1024 <= rows <= 1_000_000:
                raise ValueError('Correlation benchmark rows must be 1024..1000000')
            query("CREATE TABLE rsigma_ice_fixture.correlation_bench_hot(event_id String, ts DateTime64(6,'UTC'), tenant String, E String, User String, Value Int64) ENGINE=MergeTree ORDER BY event_id")
            query(f"INSERT INTO rsigma_ice_fixture.correlation_bench_hot SELECT leftPad(toString(number),8,'0'),fromUnixTimestamp64Micro(toInt64(100000000+number%8*1000000)),'a',if(number%32=0,'attack','other'),concat('g',leftPad(toString(intDiv(number,1024)),6,'0')),toInt64(intDiv(number,32)%2) FROM numbers({rows})")
            query("OPTIMIZE TABLE rsigma_ice_fixture.correlation_bench_hot FINAL")
            paths = []
            for part in range(4):
                target = f'warehouse/staging/correlation-bench-{part}.parquet'
                lower, upper = rows*part//4, rows*(part+1)//4
                query(f"INSERT INTO FUNCTION s3('http://rustfs:9000/{target}','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT * FROM rsigma_ice_fixture.correlation_bench_hot WHERE event_id >= '{lower:08}' AND event_id < '{upper:08}' SETTINGS output_format_parquet_row_group_size=262144")
                paths.append('s3://' + target)
            ice(*paths,create=True,table='logs.correlation_bench')
            benchmark = {'rows': rows, 'current': observe('namespaces/logs/tables/correlation_bench'), 'hot_uuid': query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='correlation_bench_hot'")}
        native = native_fixture(query, ice, observe) if any(os.environ.get(name) == '1' for name in ('RSIGMA_ICEBERG_NATIVE', 'RSIGMA_ICEBERG_MAPPING')) else None
        ecspect_native = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_NATIVE') == '1':
            # Import original SDK files unchanged: adding host columns or
            # roundtripping through the analytical reader voids SDK admission.
            fixture = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-native'
            provenance = json.loads((fixture / 'provenance.json').read_text())
            import hashlib
            for filename in ('native.parquet', 'append.parquet'):
                data = (fixture / filename).read_bytes()
                if hashlib.sha256(data).hexdigest() != provenance['files'][filename]:
                    raise RuntimeError('Native SDK fixture identity mismatch')
                command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                         '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(fixture / filename),
                         f'http://{address(s3)}:9000/warehouse/staging/sdk-{filename}'])
            ice('s3://warehouse/staging/sdk-native.parquet', create=True, table='logs.ecspect_native')
            sdk_initial = observe('namespaces/logs/tables/ecspect_native')
            raw = "s3('http://rustfs:9000/warehouse/staging/sdk-native.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_native_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_native_raw' FORMAT TSVRaw").strip()
            ice('s3://warehouse/staging/sdk-append.parquet', table='logs.ecspect_native')
            ecspect_native = {'initial': sdk_initial, 'current': observe('namespaces/logs/tables/ecspect_native'), 'hot_uuid': hot_uuid,
                              'original_sdk_files': {n: provenance['files'][n] for n in ('native.parquet', 'append.parquet')}}
        ecspect_states = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_STATES') == '1':
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-states/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-states.parquet'])
            ice('s3://warehouse/staging/ecspect-states.parquet', create=True, table='logs.ecspect_states')
            states_initial = observe('namespaces/logs/tables/ecspect_states')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect-states.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_states_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_states_raw' FORMAT TSVRaw").strip()
            query("INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/ecspect-states-append.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT * REPLACE('new-producer' AS producer) FROM rsigma_ice_fixture.ecspect_states_raw AS raw WHERE raw.occurrence_id='3' LIMIT 1")
            ice('s3://warehouse/staging/ecspect-states-append.parquet', table='logs.ecspect_states')
            ecspect_states = {'initial': states_initial, 'current': observe('namespaces/logs/tables/ecspect_states'), 'hot_uuid': hot_uuid}
        ecspect_arrays = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_ARRAYS') == '1':
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-arrays/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-arrays.parquet'])
            ice('s3://warehouse/staging/ecspect-arrays.parquet', create=True, table='logs.ecspect_arrays')
            states_initial = observe('namespaces/logs/tables/ecspect_arrays')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect-arrays.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_arrays_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_arrays_raw' FORMAT TSVRaw").strip()
            query("INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/ecspect-arrays-append.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT * REPLACE('new-producer' AS producer) FROM rsigma_ice_fixture.ecspect_arrays_raw AS raw WHERE raw.occurrence_id='5' LIMIT 1")
            ice('s3://warehouse/staging/ecspect-arrays-append.parquet', table='logs.ecspect_arrays')
            ecspect_arrays = {'initial': states_initial, 'current': observe('namespaces/logs/tables/ecspect_arrays'), 'hot_uuid': hot_uuid}
        ecspect_nested = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_NESTED') == '1':
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-nested/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-nested.parquet'])
            ice('s3://warehouse/staging/ecspect-nested.parquet', create=True, table='logs.ecspect_nested')
            states_initial = observe('namespaces/logs/tables/ecspect_nested')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect-nested.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_nested_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_nested_raw' FORMAT TSVRaw").strip()
            query("INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/ecspect-nested-append.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT * REPLACE('new-producer' AS producer) FROM rsigma_ice_fixture.ecspect_nested_raw AS raw WHERE raw.occurrence_id='5' LIMIT 1")
            ice('s3://warehouse/staging/ecspect-nested-append.parquet', table='logs.ecspect_nested')
            ecspect_nested = {'initial': states_initial, 'current': observe('namespaces/logs/tables/ecspect_nested'), 'hot_uuid': hot_uuid}
        ecspect_tuples = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_TUPLES') == '1':
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-tuples/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-tuples.parquet'])
            ice('s3://warehouse/staging/ecspect-tuples.parquet', create=True, table='logs.ecspect_tuples')
            states_initial = observe('namespaces/logs/tables/ecspect_tuples')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect-tuples.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_tuples_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_tuples_raw' FORMAT TSVRaw").strip()
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet.with_name('append.parquet')),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-tuples-append.parquet'])
            ice('s3://warehouse/staging/ecspect-tuples-append.parquet', table='logs.ecspect_tuples')
            ecspect_tuples = {'initial': states_initial, 'current': observe('namespaces/logs/tables/ecspect_tuples'), 'hot_uuid': hot_uuid}
        ecspect_sequences = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_SEQUENCES') == '1':
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-sequences/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-sequences.parquet'])
            ice('s3://warehouse/staging/ecspect-sequences.parquet', create=True, table='logs.ecspect_sequences')
            states_initial = observe('namespaces/logs/tables/ecspect_sequences')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect-sequences.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_sequences_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_sequences_raw' FORMAT TSVRaw").strip()
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet.with_name('append.parquet')),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-sequences-append.parquet'])
            ice('s3://warehouse/staging/ecspect-sequences-append.parquet', table='logs.ecspect_sequences')
            ecspect_sequences = {'initial': states_initial, 'current': observe('namespaces/logs/tables/ecspect_sequences'), 'hot_uuid': hot_uuid}
        ecspect_cardinality = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_CARDINALITY') == '1':
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-cardinality/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-cardinality.parquet'])
            ice('s3://warehouse/staging/ecspect-cardinality.parquet', create=True, table='logs.ecspect_cardinality')
            states_initial = observe('namespaces/logs/tables/ecspect_cardinality')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect-cardinality.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_cardinality_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_cardinality_raw' FORMAT TSVRaw").strip()
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet.with_name('append.parquet')),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-cardinality-append.parquet'])
            ice('s3://warehouse/staging/ecspect-cardinality-append.parquet', table='logs.ecspect_cardinality')
            ecspect_cardinality = {'initial': states_initial, 'current': observe('namespaces/logs/tables/ecspect_cardinality'), 'hot_uuid': hot_uuid}
        ecspect_variants = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_VARIANTS') == '1':
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-variants/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-variants.parquet'])
            ice('s3://warehouse/staging/ecspect-variants.parquet', create=True, table='logs.ecspect_variants')
            states_initial = observe('namespaces/logs/tables/ecspect_variants')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect-variants.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_variants_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_variants_raw' FORMAT TSVRaw").strip()
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet.with_name('append.parquet')),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-variants-append.parquet'])
            ice('s3://warehouse/staging/ecspect-variants-append.parquet', table='logs.ecspect_variants')
            ecspect_variants = {'initial': states_initial, 'current': observe('namespaces/logs/tables/ecspect_variants'), 'hot_uuid': hot_uuid}
        ecspect_trees = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_TREES') == '1':
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-trees/pooled/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-trees.parquet'])
            ice('s3://warehouse/staging/ecspect-trees.parquet', create=True, table='logs.ecspect_trees')
            states_initial = observe('namespaces/logs/tables/ecspect_trees')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect-trees.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_trees_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_trees_raw' FORMAT TSVRaw").strip()
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet.with_name('append.parquet')),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-trees-append.parquet'])
            ice('s3://warehouse/staging/ecspect-trees-append.parquet', table='logs.ecspect_trees')
            ecspect_trees = {'initial': states_initial, 'current': observe('namespaces/logs/tables/ecspect_trees'), 'hot_uuid': hot_uuid}
        ecspect_maps = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT_MAPS') == '1':
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-maps/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-maps.parquet'])
            ice('s3://warehouse/staging/ecspect-maps.parquet', create=True, table='logs.ecspect_maps')
            states_initial = observe('namespaces/logs/tables/ecspect_maps')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect-maps.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_maps_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            hot_uuid = query("SELECT toString(uuid) FROM system.tables WHERE database='rsigma_ice_fixture' AND name='ecspect_maps_raw' FORMAT TSVRaw").strip()
            # Preserve SDK key requiredness; engine re-export makes map keys nullable.
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet.with_name('append.parquet')),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect-maps-append.parquet'])
            ice('s3://warehouse/staging/ecspect-maps-append.parquet', table='logs.ecspect_maps')
            ecspect_maps = {'initial': states_initial, 'current': observe('namespaces/logs/tables/ecspect_maps'), 'hot_uuid': hot_uuid}
        ecspect = None
        if os.environ.get('RSIGMA_ICEBERG_ECSPECT') == '1':
            # Register exact SDK Parquet bytes, preserving its nested layout.
            parquet = Path(__file__).resolve().parent.parent / 'tests/fixtures/ecspect-scalar/native.parquet'
            command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                     '--user', 'rsigmaprobe:rsigmaprobe-secret', '--upload-file', str(parquet),
                     f'http://{address(s3)}:9000/warehouse/staging/ecspect.parquet'])
            ice('s3://warehouse/staging/ecspect.parquet', create=True, table='logs.ecspect')
            ecspect_initial = observe('namespaces/logs/tables/ecspect')
            raw = "s3('http://rustfs:9000/warehouse/staging/ecspect.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet')"
            query(f"CREATE TABLE rsigma_ice_fixture.ecspect_raw ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM {raw}")
            # A distinct producer yields a new publication occurrence without
            # changing document.event.id or the descriptor-selected payload.
            # Qualify the source columns: ClickHouse otherwise substitutes the
            # SELECT replacement alias in WHERE, filtering out the intended row.
            query("INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/ecspect-append.parquet','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT * REPLACE('new-producer' AS producer) FROM rsigma_ice_fixture.ecspect_raw AS raw WHERE raw.producer='p' AND raw.occurrence_id='1' LIMIT 1")
            ice('s3://warehouse/staging/ecspect-append.parquet', table='logs.ecspect')
            ecspect = {'initial': ecspect_initial, 'current': observe('namespaces/logs/tables/ecspect')}
        query("""SET allow_experimental_database_iceberg=1;
CREATE DATABASE rsigma_ice ENGINE=DataLakeCatalog('http://ice-rest-catalog:5000') SETTINGS catalog_type='rest',auth_header='Authorization: Bearer rsigma-fixture-token',storage_endpoint='http://rustfs:9000',warehouse='s3://warehouse',aws_access_key_id='rsigmaprobe',aws_secret_access_key='rsigmaprobe-secret';
CREATE USER IF NOT EXISTS team_dmz IDENTIFIED WITH jwt SETTINGS max_threads=1,max_memory_usage=200000000;
CREATE ROW POLICY dmz_cold ON rsigma_ice.`logs.events_cold` USING host_group='dmz' TO team_dmz;
GRANT SELECT ON rsigma_ice.* TO team_dmz;
GRANT SELECT ON rsigma_ice_fixture.* TO team_dmz;
GRANT SELECT ON system.columns TO team_dmz;
GRANT SELECT ON system.tables TO team_dmz;
GRANT SELECT ON system.query_log TO team_dmz;
GRANT KILL QUERY,SYSTEM FLUSH LOGS ON *.* TO team_dmz;""")
        metadata = work / 'snapshots.json'
        metadata.write_text(json.dumps({'benchmark': benchmark, 'initial': initial, 'current': current, 'ecspect': ecspect, 'native': native, 'ecspect_states': ecspect_states, 'ecspect_arrays': ecspect_arrays, 'ecspect_nested': ecspect_nested, 'ecspect_tuples': ecspect_tuples, 'ecspect_sequences': ecspect_sequences, 'ecspect_cardinality': ecspect_cardinality, 'ecspect_variants': ecspect_variants, 'ecspect_trees': ecspect_trees, 'ecspect_maps': ecspect_maps, 'ecspect_native': ecspect_native}))
        (work / 'native-metadata.tsv').write_text(query("DESCRIBE TABLE rsigma_ice.`logs.events_cold`; SELECT count() FROM rsigma_ice.`logs.events_cold`; SELECT database,name,toString(uuid),engine FROM system.tables WHERE database='rsigma_ice'; SELECT name,type FROM system.columns WHERE database='rsigma_ice'; DESCRIBE TABLE system.iceberg_history; SELECT * FROM system.iceberg_history WHERE database='rsigma_ice'; DESCRIBE TABLE system.iceberg_files;"))
        print(f'Iceberg append fixture ready; artifacts: {work}', flush=True)
        return subprocess.run(sys.argv[1:], env=dict(os.environ, RSIGMA_ICEBERG_METADATA=str(metadata),
            RSIGMA_ICEBERG_CATALOG_URL=f'http://{address(catalog)}:5000/v1/namespaces/logs/tables/events_cold',
            RSIGMA_ICEBERG_CATALOG_TOKEN='rsigma-fixture-token')).returncode
    finally:
        for name in (loader, catalog, s3):
            logs = command(['docker', 'logs', name], check=False)
            (work / f'{name}.log').write_text(logs.stdout + logs.stderr)
            command(['docker', 'rm', '-fv', name], check=False)
        if connected:
            command(['docker', 'network', 'disconnect', network, ch], check=False)
        command(['docker', 'network', 'rm', network], check=False)


if __name__ == '__main__':
    sys.exit(main())
