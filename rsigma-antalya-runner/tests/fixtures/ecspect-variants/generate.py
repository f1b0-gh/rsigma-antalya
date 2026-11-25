"""Generate with an explicitly selected original ECSpect SDK and PyArrow."""
import argparse
import hashlib
import json
from pathlib import Path

import ecspect_sdk
import pyarrow as pa
import pyarrow.parquet as pq
from ecspect_sdk import AnalyticsSchema, Profile, Publication, _native
from ecspect_sdk.analytics_schema import canonical


def variant(arms):
    return {'type': 'variant', 'arms': {
        'v_' + hashlib.sha256(canonical(arm)).hexdigest(): arm for arm in arms
    }}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    output = parser.parse_args().output
    output.mkdir()
    compact = variant([{'type': kind} for kind in
                       ['string', 'bool', 'int64', 'uint64_decimal', 'float64']])
    complex_value = variant([
        {'type': 'string'},
        {'type': 'object', 'properties': {
            'name': {'type': 'string'}, 'score': {'type': 'int64'}}},
        {'type': 'list', 'items': {'type': 'string'}},
        {'type': 'tuple', 'items': [{'type': 'int64'}, {'type': 'string'}]},
    ])
    base = Path(__file__).resolve().parent.parent / 'ecspect-scalar/descriptor.json'
    descriptor = json.loads(base.read_text())
    descriptor['layout']['properties'].update(
        compact=compact, complex=complex_value,
        many={'type': 'list', 'scalar_or_list': True, 'items': compact})
    schema = AnalyticsSchema(profile=Profile(**descriptor['profile']),
        layout=descriptor['layout'], dataset=descriptor['dataset'],
        source_pins=descriptor['source_pins'])
    missing = object()
    values = [missing, None, 'ALPHA', True, -1, 0,
              9223372036854775808, 18446744073709551615, 1.5, -0.0]
    complex_values = [missing, None, 'ALPHA', {'name': 'A', 'score': 1},
                      ['X', 'y'], [2, 'two'], [], {}, [None, 'x'], {'name': 'B'}]
    rows, events = [], []
    for index, (scalar, structured) in enumerate(zip(values, complex_values)):
        document = {
            '@timestamp': '1970-01-01T00:00:01Z', 'ecs': {'version': '9.5.0'},
            'ecspect': {'class': 'authentication', 'activity': 'logon'},
            'event': {'dataset': 'identity.events', 'kind': 'event', 'id': str(index)},
            'user': {'id': '42'},
        }
        if scalar is not missing:
            document['compact'] = scalar
            document['many'] = scalar if scalar is None or index in (3, 8) else [scalar, 'X', None]
        if structured is not missing:
            document['complex'] = structured
        publication = Publication(tenant='a', producer='p', occurrence_id=str(index), document=document)
        row = schema.encode(publication)
        if canonical(schema.decode(row).model_dump(mode='json')) != canonical(publication.model_dump(mode='json')):
            raise ValueError('SDK roundtrip changed value/type')
        rows.append(row)
        events.append(publication.model_dump(mode='json'))
    table = pa.Table.from_pylist(rows, schema=schema.arrow_schema())
    pq.write_table(table, output / 'native.parquet')
    back = pq.read_table(output / 'native.parquet')
    if not back.equals(table):
        raise ValueError('Parquet roundtrip differs')
    for row, event in zip(back.to_pylist(), events):
        if canonical(schema.decode(row).model_dump(mode='json')) != canonical(event):
            raise ValueError('Decoded Parquet differs')
    appended = Publication(tenant='a', producer='new-producer', occurrence_id='7', document=events[7]['document'])
    appended_table = pa.Table.from_pylist([schema.encode(appended)], schema=schema.arrow_schema())
    pq.write_table(appended_table, output / 'append.parquet')
    appended_back = pq.read_table(output / 'append.parquet')
    if not appended_back.equals(appended_table) or canonical(schema.decode(appended_back.to_pylist()[0]).model_dump(mode='json')) != canonical(appended.model_dump(mode='json')):
        raise ValueError('Appended Parquet roundtrip differs')
    (output / 'descriptor.json').write_bytes(canonical(schema.descriptor))
    (output / 'events.json').write_bytes(canonical(events))
    (output / 'schema-id.txt').write_text(schema.schema_id + '\n')
    (output / 'arrow-schema.txt').write_text(str(table.schema))
    source_root = Path(ecspect_sdk.__file__).parent
    report = {
        'schema_id': schema.schema_id, 'pyarrow_version': pa.__version__, 'rows': len(rows),
        'append_rows': 1, 'append_source_index': 7,
        'sdk_sources': {'ecspect_sdk/' + p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                        for p in sorted(source_root.glob('*.py'))},
        'native_sha256': hashlib.sha256(Path(_native.__file__).read_bytes()).hexdigest(),
        'roundtrip': 'passed',
        'files': {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in output.iterdir()},
    }
    (output / 'provenance.json').write_text(json.dumps(report, indent=2) + '\n')
    print(schema.schema_id, len(rows))


if __name__ == '__main__':
    main()
