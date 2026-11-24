"""Generate a fresh fixture using the explicitly selected ECSpect SDK on PYTHONPATH.

The native extension must be supplied by the caller. No SDK install, network,
catalogue write or table creation occurs here. Keep its fingerprint with results.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from ecspect_sdk import AnalyticsSchema, Profile, Publication, _native
from ecspect_sdk.analytics_schema import canonical


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    parent = args.output.absolute().parent
    if any(p.is_symlink() for p in (parent, *parent.parents)) or parent.stat().st_uid != os.getuid():
        raise ValueError('Output parent must be owned and must not traverse a symlink')
    args.output.mkdir(mode=0o700)  # Exclusive; never replace qualification inputs.
    selection = Path(__file__).resolve().parents[3] / 'examples/catalogue-identity/ecspect-selection.json'
    descriptor = json.loads(selection.read_text())['descriptor']
    layout = descriptor['layout']
    # Explicit scalar selection, not reinterpretation of tree references.
    layout['properties']['user']['properties'] = {
        name: {'type': 'string'} for name in ('id', 'name', 'domain')}
    schema = AnalyticsSchema(profile=Profile(**descriptor['profile']), layout=layout,
        dataset='identity.events', source_pins=descriptor['source_pins'])
    rows = []
    for producer, occurrence in [('p', '1'), ('p', '2'), ('q', '1'), ('p', '1')]:
        item = Publication(tenant='team', producer=producer, occurrence_id=occurrence, document={
            '@timestamp': '2026-11-17T12:00:00.000001Z', 'ecs': {'version': '9.5.0'},
            'ecspect': {'class': 'authentication', 'activity': 'logon'},
            'event': {'dataset': 'identity.events', 'kind': 'event', 'id': occurrence},
            'user': {'id': '42', 'name': 'alice', 'domain': 'example'},
        })
        row = schema.encode(item)
        if schema.decode(row) != item:
            raise ValueError('ECSpect reconstruction differs from the publication')
        rows.append(row)
    table = pa.Table.from_pylist(rows, schema=schema.arrow_schema())
    pq.write_table(table, args.output / 'native.parquet')
    if not pq.read_table(args.output / 'native.parquet').equals(table):
        raise ValueError('Parquet reconstruction differs from the Arrow table')
    (args.output / 'descriptor.json').write_bytes(canonical(schema.descriptor))
    (args.output / 'schema-id.txt').write_text(schema.schema_id)
    with Path(_native.__file__).open('rb') as stream:
        native = hashlib.file_digest(stream, 'sha256').hexdigest()
    report = {'schema_id': schema.schema_id, 'native_sha256': native, 'rows': len(rows),
              'pyarrow_version': pa.__version__, 'roundtrip': 'passed'}
    (args.output / 'generation.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report))


if __name__ == '__main__':
    main()
