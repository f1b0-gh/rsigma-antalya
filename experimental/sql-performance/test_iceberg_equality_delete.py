"""Live equality-delete regression. See docs/qualification/sql-performance.md for the exporter and dependencies."""
import json
import os
from pathlib import Path
import tempfile
import unittest

import common
from iceberg import Iceberg
from iceberg_runner import IcebergServices, RunnerClient, prepared_query
from run_iceberg_runner import export, save


def commit_equality_delete(ice, name, value):
    # PyIceberg 0.10 exposes the v2 manifest format without a public equality-delete writer.
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyiceberg.catalog.rest import RestCatalog
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.manifest import (DataFile, DataFileContent, FileFormat, ManifestContent,
                                    ManifestEntry, ManifestEntryStatus, ManifestWriterV2)
    from pyiceberg.table.snapshots import Operation
    from pyiceberg.table.update.snapshot import _FastAppendFiles
    from pyiceberg.typedef import Record

    class DeleteManifest(ManifestWriterV2):
        def content(self):
            return ManifestContent.DELETES

        @property
        def _meta(self):
            return dict(super()._meta, content="deletes")

    class RowDelta(_FastAppendFiles):
        def _manifests(self):
            meta = self._transaction.table_metadata
            with DeleteManifest(meta.spec(), meta.schema(), self.new_manifest_output(),
                                self._snapshot_id, self._compression) as writer:
                for file in self._added_data_files:
                    writer.add(ManifestEntry.from_args(status=ManifestEntryStatus.ADDED,
                                                       snapshot_id=self._snapshot_id, data_file=file))
            return [writer.to_manifest_file(), *self._existing_manifests()]

    properties = {'s3.endpoint': f'http://{ice.address(ice.s3)}:9000', 's3.region': 'us-east-1',
                  's3.access-key-id': 'rsigmaprobe', 's3.secret-access-key': 'rsigmaprobe-secret',
                  'py-io-impl': 'pyiceberg.io.pyarrow.PyArrowFileIO'}
    catalog = RestCatalog('fixture', uri=f'http://{ice.address(ice.catalog)}:5000',
                          token='rsigma-fixture-token', **properties)
    table = catalog.load_table(('logs', name))
    table.io = PyArrowFileIO(properties)
    field_id = table.schema().find_field('id').field_id
    field = pa.field('id', pa.string(), nullable=False, metadata={'PARQUET:field_id': str(field_id)})
    path = f's3://warehouse/staging/{name}-equality.parquet'
    with table.io.new_output(path).create() as stream:
        pq.write_table(pa.table([[value]], schema=pa.schema([field])), stream)
    file = DataFile.from_args(content=DataFileContent.EQUALITY_DELETES, file_path=path,
                              file_format=FileFormat.PARQUET, partition=Record(), record_count=1,
                              file_size_in_bytes=len(table.io.new_input(path)), equality_ids=[field_id])
    file.spec_id = table.spec().spec_id
    with table.transaction() as tx:
        delta = RowDelta(operation=Operation.DELETE, transaction=tx, io=table.io)
        delta.append_data_file(file)
        delta.commit()


@unittest.skipUnless(os.environ.get('RSIGMA_ICEBERG_QUERY_EXPORTER'),
                     'requires Docker and a built iceberg_queries test binary')
class EqualityDeleteTests(unittest.TestCase):
    def test_pinned_tumbling_count_keeps_the_surviving_occurrence(self):
        exporter = Path(os.environ['RSIGMA_ICEBERG_QUERY_EXPORTER'])
        with tempfile.TemporaryDirectory() as tmp, IcebergServices(Path(tmp)) as services:
            out, client = Path(tmp), RunnerClient(services)
            with Iceberg(services, client, out) as ice:
                data = 's3://warehouse/staging/signed.parquet'
                client.raw("""INSERT INTO FUNCTION s3('http://rustfs:9000/warehouse/staging/signed.parquet',
                    'rsigmaprobe','rsigmaprobe-secret','Parquet')
                    SELECT toString(number) AS id, fromUnixTimestamp64Micro(1000000) AS ts,
                           'a' AS tenant, if(number<2,NULL,toInt64(number)-4) AS Signed FROM numbers(7)""")
                ice.import_files([data], 'signed')
                commit_equality_delete(ice, 'signed', '3')
                meta = ice.observe('namespaces/logs/tables/signed')['metadata']
                snapshot = meta['current-snapshot-id']
                summary = next(s['summary'] for s in meta['snapshots'] if s['snapshot-id'] == snapshot)
                self.assertEqual((summary['total-equality-deletes'], summary['total-position-deletes']), ('1', '0'))
                relation = 'exp_ice.`logs.signed`'
                columns = client.rows(f'DESCRIBE TABLE {relation}', {'iceberg_snapshot_id': str(snapshot)})[0]
                rules_path = common.ROOT / 'rsigma-antalya-runner/tests/fixtures/ecspect-numeric/rules.yml'
                negative, _, count = rules_path.read_text().split('---')
                fixture = dict(database='exp_ice', table='logs.signed', table_uuid=meta['table-uuid'],
                               snapshot_id=snapshot, columns=[r[:2] for r in columns],
                               cases=[{'name': 'count', 'yaml': negative + '---' + count,
                                       'from': 0, 'to': 10_000_000, 'history': 10_000_000}])
                save(out / 'fixture.json', fixture)
                queries = export(exporter, out / 'fixture.json', out / 'queries.json')['count']
                [query] = [prepared_query(q, snapshot) for q in queries
                           if q['rule_id'] == '63000003-3333-4333-8333-333333333333']
                text, _ = client.raw(query.sql + ' FORMAT JSON', query.settings)
                [finding] = json.loads(text)['data']
                self.assertEqual((finding['correlation_bucket'], finding['event_count']), (0, 1))
                self.assertEqual([(row['event_id'], row['timestamp'], row['detection'])
                                  for row in finding['__rsigma_contributions']],
                                 [('2', 1_000_000, 'negative')])
                # This smaller clock projection isolates the reader failure on the pinned build.
                rows, _ = client.rows(f'SELECT toUnixTimestamp64Micro(ts) AS t,count() FROM {relation} '
                                      'WHERE Signed<0 AND t<=1000000 GROUP BY t', query.settings)
                self.assertEqual(rows, [[1_000_000, 1]])
                self.assertEqual(query.settings.get('optimize_move_to_prewhere'), '0')
