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
    properties['optional'] = {'type': 'mixed_object', 'values': {'type':'string'}, 'properties': {
        'label': {'type': 'string'},
        'items': {'type': 'list', 'items': {'type': 'object', 'properties': {
            'name': {'type': 'string'}, 'n': {'type': 'uint64_decimal'}, 'bits': {'type': 'float64'}}}},
        'flags': {'type': 'list', 'items': {'type': 'bool'}}}}
    properties['labels'] = {'type':'map','values': properties['optional']['properties']['items']['items']}
    schema = AnalyticsSchema(profile=Profile(**descriptor['profile']),
        layout=descriptor['layout'], dataset=descriptor['dataset'],
        source_pins=descriptor['source_pins'])
    missing = object()
    publications, rows = [], []
    for index, value in enumerate([missing, None, {}, {'label': None, 'items': None, 'flags': []}, {'label': '', 'items': [], 'flags': [True, False]}, {'label': 'alice', 'items': [None, {}, {'name': 'alice', 'n': 18446744073709551615, 'bits': -0.0}, {'name': None, 'n': 0, 'bits': 1.5}], 'flags': None}]):
        document = {
            '@timestamp': '1970-01-01T00:00:01Z', 'ecs': {'version': '9.5.0'},
            'ecspect': {'class': 'authentication', 'activity': 'logon'},
            'event': {'dataset': 'identity.events', 'kind': 'event', 'id': str(index)},
            'user': {'id': '42'},
        }
        if value is not missing:
            document['optional'] = value
            if isinstance(value, dict) and index >= 3:
                value['x/y~z'] = [None, '', 'alice'][index-3]
            document['labels'] = [None, None, {}, {'a.b/~':None}, {'a.b/~':{}, '':{'name':'ignored'}}, {'a.b/~':{'name':'alice','n':18446744073709551615,'bits':-0.0}, 'alice':{'name':None,'n':0,'bits':1.5}, 'unselected':{'name':'ignored'}}][index]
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
    appended = table.take(pa.array([5]))
    appended = appended.set_column(appended.schema.get_field_index('producer'),
        appended.schema.field('producer'), pa.array(['new-producer']))
    pq.write_table(appended, args.output / 'append.parquet')
    expected = dict(publications[5], producer='new-producer')
    if schema.decode(pq.read_table(args.output / 'append.parquet').to_pylist()[0]).model_dump(mode='json') != expected:
        raise ValueError('Append Parquet changed the SDK publication')
    (args.output / 'descriptor.json').write_bytes(canonical(schema.descriptor))
    (args.output / 'events.json').write_bytes(canonical(publications))
    (args.output / 'schema-id.txt').write_text(schema.schema_id + '\n')
    with Path(_native.__file__).open('rb') as stream:
        native = hashlib.file_digest(stream, 'sha256').hexdigest()
    source_root = Path(ecspect_sdk.__file__).parent
    report = {'schema_id': schema.schema_id, 'rows': len(rows), 'pyarrow_version': pa.__version__,
        'native_sha256': native, 'roundtrip': 'passed', 'states': [0, 1, 2, 2, 2, 2],
        'sdk_sources': {'ecspect_sdk/' + p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                        for p in sorted(source_root.glob('*.py'))},
        'files': {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                  for p in sorted(args.output.iterdir()) if p.is_file()}}
    (args.output / 'provenance.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report))


if __name__ == '__main__':
    main()
