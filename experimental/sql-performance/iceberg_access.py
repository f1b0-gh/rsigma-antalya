"""Bounded fixture inspection for Iceberg access-path experiments."""
import common  # Resolve the repository performance helpers.
from services import command


def unique_map(pairs):
    result = {}
    for pair in pairs:
        if isinstance(pair, dict):
            if set(pair) != {'key', 'value'}:
                raise ValueError('Unexpected Iceberg metric tuple')
            key, value = pair['key'], pair['value']
        else:
            key, value = pair
        if type(key) is not int or key <= 0:
            raise ValueError('Invalid Iceberg metric field ID')
        if key in result:
            raise ValueError('Duplicate Iceberg metric field ID')
        result[key] = value
    return result


def timestamp_metrics(schema, entries, lower, upper):
    fields = [f for f in schema['fields'] if f['name'] == 'ts']
    if len(fields) != 1 or fields[0]['type'] not in ('timestamp', 'timestamptz'):
        raise ValueError('Fixture requires one microsecond timestamp field')
    field_id = fields[0]['id']
    result = []
    for status, path, count, lows, highs, nulls in entries:
        if status == 2:  # Deleted manifest entry, not a live candidate.
            continue
        lo, hi = unique_map(lows).get(field_id), unique_map(highs).get(field_id)
        null_count = unique_map(nulls).get(field_id)
        values = []
        for bound in (lo, hi):
            if bound is None:
                values.append(None)
            else:
                data = bytes.fromhex(bound)
                if len(data) != 8:
                    raise ValueError('Timestamp bound must contain eight bytes')
                values.append(int.from_bytes(data, 'little', signed=True))
        lo, hi = values
        if lo is not None and hi is not None and lo > hi:
            raise ValueError('Inverted Iceberg timestamp bounds')
        result.append({'path': path, 'rows': count, 'field_id': field_id,
                       'lower_micros': lo, 'upper_micros': hi, 'null_count': null_count,
                       'zero_null_count': type(null_count) is int and null_count == 0,
                       'bounds_exclude_window': (lo is not None and lo > upper) or (hi is not None and hi < lower)})
    return result


def s3(path, format_name):
    if not path.startswith('s3://warehouse/') or "'" in path or format_name not in ('Avro', 'Parquet', 'ParquetMetadata'):
        raise ValueError('Unexpected owned fixture path or format')
    return "s3('http://rustfs:9000/"+path[5:]+"','rsigmaprobe','rsigmaprobe-secret','"+format_name+"')"


def inspect_manifest(client, metadata):
    snapshot = metadata['current-snapshot-id']
    manifest_list = next(s['manifest-list'] for s in metadata['snapshots'] if s['snapshot-id'] == snapshot)
    manifests = client.rows(f'SELECT manifest_path FROM {s3(manifest_list, "Avro")}')[0]
    entries = []
    for (path,) in manifests:
        entries += client.rows(f"SELECT status,data_file.file_path,data_file.record_count,arrayMap(x -> (x.1,hex(x.2)),data_file.lower_bounds),arrayMap(x -> (x.1,hex(x.2)),data_file.upper_bounds),data_file.null_value_counts FROM {s3(path, 'Avro')}")[0]
    return entries


def upload(ice, source, path):
    if not path.startswith('s3://warehouse/'):
        raise ValueError('Unexpected upload destination')
    command(['curl', '-fsS', '--max-time', '30', '--noproxy', '*', '--aws-sigv4',
             'aws:amz:us-east-1:s3', '--user', 'rsigmaprobe:rsigmaprobe-secret',
             '--upload-file', str(source), 'http://'+ice.address(ice.s3)+':9000/'+path[5:]])


def shared_detections(queries):
    """Experimental fixture batch; no authorization or general converter API."""
    import re
    from harness import Query
    if not 2 <= len(queries) <= 16:
        raise ValueError('Shared fixture batch requires two to sixteen detections')
    prefix = None
    settings = None
    terms = []
    for rule_id, query in queries:
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',rule_id) or query.batch or query.format != 'JSON':
            raise ValueError('Unexpected fixture detection profile')
        marker='SELECT * FROM (SELECT * FROM __rsigma_input WHERE '
        if query.sql.count(marker) != 1 or not query.sql.endswith(')'):
            raise ValueError('Expected flat prepared detection SQL')
        source,predicate=query.sql.split(marker)
        if prefix is not None and (source != prefix or query.settings != settings):
            raise ValueError('Cannot share incompatible source scans')
        prefix,settings=source,query.settings
        terms.append("('"+rule_id+"',ifNull(("+predicate[:-1]+"),0))")
    sql=prefix+'SELECT __rsigma_input.*,tupleElement(__rsigma_hit,1) AS rule_id FROM __rsigma_input ARRAY JOIN arrayFilter(x -> tupleElement(x,2),['+','.join(terms)+']) AS __rsigma_hit'
    return Query(sql,dict(settings))


def require_access_counters(counters, query_ids):
    if counters.get('status') != 'available':
        raise ValueError('Physical counters unavailable')
    rows={r[0]:r for r in counters.get('rows',[]) if r}
    names=('ParquetReadRowGroups','ParquetPrunedRowGroups','IcebergMinMaxIndexPrunedFiles','IcebergPartitionPrunedFiles')
    for query_id in query_ids:
        row=rows.get(query_id,[])
        if len(row)!=6 or not isinstance(row[5],dict):
            raise ValueError('Missing measured query counters')
        activity=[row[5].get(name,0) for name in names]
        if any(type(n) is not int or n<0 for n in activity) or sum(activity)==0:
            raise ValueError('No supported Iceberg/Parquet activity counters')


def require_pipeline_counters(counters, query_ids_by_tier):
    """Every stage of this nonempty fixture must actually read its storage tier."""
    if counters.get('status') != 'available':
        raise ValueError('Missing query counters')
    if set(query_ids_by_tier) != {'cold', 'hot'}:
        raise ValueError('Expected both pipeline storage tiers')
    rows = {r[0]: r for r in counters.get('rows', []) if r}
    for tier, query_ids in query_ids_by_tier.items():
        counter = 'ParquetReadRowGroups' if tier == 'cold' else 'SelectedMarks'
        for query_id in query_ids:
            row = rows.get(query_id, [])
            if len(row) != 6 or not isinstance(row[5], dict):
                raise ValueError('Missing measured query counters')
            activity = row[5].get(counter, 0)
            if type(activity) is not int or activity <= 0:
                raise ValueError('Missing physical pipeline activity: ' + counter)
