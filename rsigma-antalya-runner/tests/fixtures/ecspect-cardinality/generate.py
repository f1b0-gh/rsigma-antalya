"""Generate using an explicitly selected, installed ECSpect SDK and PyArrow."""
import argparse
import hashlib
import json
from pathlib import Path

import ecspect_sdk
import pyarrow as pa
import pyarrow.parquet as pq
from ecspect_sdk import AnalyticsSchema, Profile, Publication, _native
from ecspect_sdk.analytics_schema import canonical


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir()  # Exclusive; never overwrite existing fixture evidence.
    base = Path(__file__).resolve().parent.parent / 'ecspect-scalar/descriptor.json'
    descriptor = json.loads(base.read_text())
    properties = descriptor['layout']['properties']
    def wrapped(item):
        return {'type':'list','scalar_or_list':True,'items':item}
    properties['name'] = wrapped({'type':'string'})
    properties['metric'] = wrapped({'type':'int64'})
    properties['floating'] = wrapped({'type':'float64'})
    properties['object'] = wrapped({'type':'object','properties':{
        'name':{'type':'string'}, 'tags':wrapped({'type':'string'})}})
    properties['many'] = {'type':'list','items':wrapped({'type':'string'})}
    properties['plain'] = {'type':'string'}
    properties['listonly'] = {'type':'list','items':{'type':'bool'}}
    properties['tupleonly'] = {'type':'tuple','items':[{'type':'string'}]}
    schema = AnalyticsSchema(profile=Profile(**descriptor['profile']),
        layout=descriptor['layout'], dataset=descriptor['dataset'],
        source_pins=descriptor['source_pins'])
    missing = object()
    publications, rows = [], []
    cases = [missing, None, [], 'alpha', ['alpha','beta',None], '', [''], ['unicode é "']]
    objects = [missing, None, [], {'name':'alpha','tags':'single'},
               [{'name':'alpha','tags':['x',None]},{'name':'beta','tags':[]}], {}, [None], [{'tags':None}]]
    for index, value in enumerate(cases):
        document = {
            '@timestamp': '1970-01-01T00:00:01Z', 'ecs': {'version': '9.5.0'},
            'ecspect': {'class': 'authentication', 'activity': 'logon'},
            'event': {'dataset': 'identity.events', 'kind': 'event', 'id': str(index)},
            'user': {'id': '42'}, 'plain':'plain', 'listonly':[True,False],
            'tupleonly': [] if index % 2 == 0 else ['fixed'],
            'many':['x',['y',None],None,[]],
            'floating': [1.5,-0.0] if index==4 else -0.0,
        }
        if value is not missing:
            document['name'] = value
            document['object'] = objects[index]
            document['metric'] = None if value is None else ([9223372036854775807,None,-9223372036854775808] if isinstance(value,list) else 9223372036854775807)
        item = Publication(tenant='a', producer='p', occurrence_id=str(index), document=document)
        row = schema.encode(item)
        if schema.decode(row) != item:
            raise ValueError('SDK roundtrip changed the publication')
        publications.append(item.model_dump(mode='json'))
        rows.append(row)
    table = pa.Table.from_pylist(rows, schema=schema.arrow_schema())
    pq.write_table(table, args.output / 'native.parquet')
    readback = pq.read_table(args.output / 'native.parquet')
    if not table.equals(readback):
        raise ValueError('Parquet changed the analytical rows')
    for row, item in zip(readback.to_pylist(), publications):
        if schema.decode(row).model_dump(mode='json') != item:
            raise ValueError('Parquet roundtrip changed the publication')
    appended = Publication(**{**publications[4], 'producer': 'new-producer'})
    appended_row = schema.encode(appended)
    if schema.decode(appended_row) != appended:
        raise ValueError('SDK changed the appended publication')
    pq.write_table(pa.Table.from_pylist([appended_row], schema=schema.arrow_schema()), args.output / 'append.parquet')
    for row in pq.read_table(args.output / 'append.parquet').to_pylist():
        if schema.decode(row) != appended:
            raise ValueError('Parquet changed the appended publication')
    (args.output / 'descriptor.json').write_bytes(canonical(schema.descriptor))
    (args.output / 'events.json').write_bytes(canonical(publications))
    (args.output / 'schema-id.txt').write_text(schema.schema_id + '\n')
    with Path(_native.__file__).open('rb') as stream:
        native = hashlib.file_digest(stream, 'sha256').hexdigest()
    source_root = Path(ecspect_sdk.__file__).parent
    report = {'schema_id': schema.schema_id, 'rows': len(rows), 'pyarrow_version': pa.__version__,
        'native_sha256': native, 'roundtrip': 'passed', 'states': [0, 1, 2, 2, 2, 2, 2, 2],
        'sdk_sources': {'ecspect_sdk/' + p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                        for p in sorted(source_root.glob('*.py'))},
        'files': {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                  for p in sorted(args.output.iterdir()) if p.is_file()}}
    (args.output / 'provenance.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report))


if __name__ == '__main__':
    main()
