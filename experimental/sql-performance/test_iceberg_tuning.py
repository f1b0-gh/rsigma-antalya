import importlib.util
import tempfile
import unittest
from pathlib import Path


class TuningTests(unittest.TestCase):
    def test_bloom_oracle_covers_present_absent_and_permuted_keys(self):
        from iceberg_bloom import matching_id, predicate
        self.assertEqual(predicate(42, 'key'), 'key=42')
        self.assertEqual(predicate(42, 'typed_key'), 'key=toInt64(42)')
        self.assertEqual(predicate(42, 'token'), "token='00000042'")
        for key, kind in ((-1, 'key'), (2_000_000, 'key'), (42, 'unknown')):
            with self.assertRaises(ValueError):
                predicate(key, kind)
        for size in (8192, 1000000):
            for key in (0, 42, 43, 2*size-2):
                actual = matching_id(size, key)
                if key % 2:
                    self.assertEqual(actual, [])
                else:
                    self.assertEqual(((actual[0][0]*8191) % size)*2, key)
            with self.assertRaises(ValueError):
                matching_id(size, 2*size)

    def test_selective_page_probe_checks_identity_and_snapshot(self):
        from unittest.mock import Mock
        from execution import SemanticMismatch
        from run_iceberg_tuning import selective_pages
        client = Mock()
        client.execute.side_effect = lambda query: ([[7]], {'wall_ns': 10, 'engine': {'query_id': 'id'}})
        sources = {'baseline': {'binding': 'owned', 'rows': 8, 'snapshot': 42}}
        result = selective_pages(client, sources, 1, 1)
        self.assertEqual(len(result['baseline']['samples']), 6)
        for call in client.execute.call_args_list:
            self.assertEqual(call.args[0].settings['iceberg_snapshot_id'], '42')
        client.execute.side_effect = lambda query: ([[6]], {'wall_ns': 10, 'engine': {'query_id': 'id'}})
        with self.assertRaises(SemanticMismatch):
            selective_pages(client, sources, 1, 1)

    def test_layout_count_profile_preserves_row_gates_and_correlations(self):
        from unittest.mock import patch
        from run_iceberg_tuning import compiled_queries
        def compile_query(binary, case, database, table, mode, *, direct_count=False):
            self.assertEqual((database, table), ('default', 'bound'))
            if direct_count:
                self.assertEqual(case.kind, 'detection')
            return {'queries': ['count' if direct_count else 'rows']}
        with patch('run_iceberg_tuning.compile_rsigma', side_effect=compile_query):
            for direct in (True, False):
                queries = compiled_queries('binary', {'binding':'bound'}, direct_count=direct)
                for name, query in queries.items():
                    self.assertEqual(query['queries'], ['rows'])
                    self.assertEqual('count_query' in query, direct and name == 'contains')

    def test_plans_use_executed_wrapper_and_selected_settings(self):
        from unittest.mock import Mock
        from run_iceberg_tuning import measured_plans
        client = Mock()
        client.plans.return_value = {}
        sample = {'variant': 'finalist', 'sql': 'SELECT count() FROM (SELECT id FROM t) FORMAT JSON',
                  'settings': {'iceberg_snapshot_id': '42', 'input_format_parquet_max_block_size': '262144'}}
        measured_plans(client, {'finalists': {'contains': {'samples': [sample, sample]}}})
        client.plans.assert_called_once()
        query = client.plans.call_args.args[0]
        self.assertEqual(query.sql, sample['sql'].removesuffix(' FORMAT JSON'))
        self.assertEqual(query.settings, sample['settings'])

    def test_reader_admission_rejects_equal_count_with_wrong_ids(self):
        import json
        from unittest.mock import Mock, patch
        from cases import event
        from execution import SemanticMismatch
        from run_iceberg_tuning import qualify
        client = Mock()
        client.raw.return_value = (json.dumps({'data': [event(i) for i in range(8)]}), 'query')
        settings = {'input_format_parquet_max_block_size': '262144'}
        with patch('run_iceberg_tuning.timing', return_value=([99, 100, 101, 102], {})) as timing:
            with self.assertRaises(SemanticMismatch):
                qualify(Mock(), client, {'snapshot': 42, 'binding': 'owned', 'rows': 8},
                        {'contains': {}}, settings)
            self.assertEqual(timing.call_args.args[-2:], (settings, True))

    def test_elastic_batches_are_canonical_and_layout_independent(self):
        from run_storage_comparison import elastic_batches
        batches = list(elastic_batches(4001))
        self.assertEqual([len(b) for b in batches], [2000, 2000, 1])
        self.assertEqual([row['id'] for batch in batches for row in batch], list(range(4001)))

    def test_cache_evidence_requires_cold_fill_warm_hits_and_off_control(self):
        from run_iceberg_tuning import verify_cache
        cold = {'contains': {'query_id': 'cold'}}
        measured = {'contains': {'samples': [{'query_id': 'warm', 'variant': 'warm'},
                                             {'query_id': 'off', 'variant': 'off'}]}}
        def counters(warm_bytes=12, cold_bytes=12, off_bytes=0):
            return {'rows': [[qid, 1, 1, 1, 1, events] for qid, events in (
                ('cold', {'CachedReadBufferReadFromSourceBytes': cold_bytes}),
                ('warm', {'CachedReadBufferReadFromCacheBytes': warm_bytes}),
                ('off', {'CachedReadBufferReadFromCacheBytes': off_bytes}))]}
        verify_cache(counters(), cold, measured)
        for options in ({'warm_bytes': 0}, {'cold_bytes': 0}, {'off_bytes': 1}):
            with self.assertRaises(ValueError):
                verify_cache(counters(**options), cold, measured)

    def test_layout_bounds_and_complete_id_coverage(self):
        from iceberg_tuning import Layout, fixture_ids
        for options in ({'files': 0}, {'files': 65}, {'row_group_size': 0},
                        {'row_group_size': 1_000_001}, {'compression': 'invalid'},
                        {'order': 'random'}, {'name': "bad'"}, {'dictionary': 'yes'}):
            with self.assertRaises(ValueError):
                Layout(**options)
        for size in (8, 19, 8192):
            for order in ('id', 'time'):
                profile = Layout(files=4, order=order)
                parts = [list(fixture_ids(size, p, profile)) for p in range(min(size, profile.files))]
                ids = [i for part in parts for i in part]
                self.assertEqual(sorted(ids), list(range(size)))
                if order == 'time':
                    self.assertEqual(ids, sorted(ids, key=lambda i: (i % 8, i)))
        with self.assertRaises(ValueError):
            fixture_ids(8, 16, Layout())

    @unittest.skipUnless(importlib.util.find_spec('pyarrow'), 'optional pyarrow fixture dependency')
    def test_layout_changes_preserve_every_logical_field(self):
        from iceberg_tuning import Layout, fixture_ids
        from storage_comparison import write_fixture
        from cases import event
        import pyarrow.parquet as pq
        import datetime
        with tempfile.TemporaryDirectory() as directory:
            reference = None
            for profile in (Layout(), Layout(files=1, row_group_size=2),
                            Layout(files=4, order='time', compression='snappy'),
                            Layout(files=2, dictionary=False, compression='none')):
                rows = []
                for part in range(min(19, profile.files)):
                    path = Path(directory)/f'{part}.parquet'
                    ids = fixture_ids(19, part, profile)
                    record = write_fixture(path, ids, profile)
                    self.assertEqual(record['writer']['row_group_size'], profile.row_group_size)
                    self.assertEqual(record['rows'], len(ids))
                    self.assertTrue(all(c['column_index'] and c['offset_index'] for c in record['page_indexes']))
                    self.assertEqual(record['row_groups'], (len(ids)+profile.row_group_size-1)//profile.row_group_size)
                    rows.extend(pq.read_table(path).to_pylist())
                rows.sort(key=lambda row: row['id'])
                if reference is None:
                    reference = rows
                self.assertEqual(rows, reference)
                for row in rows:
                    expected = event(row['id'])
                    expected['@timestamp'] = datetime.datetime.fromisoformat(expected['@timestamp'].replace('Z', '+00:00'))
                    self.assertEqual(row, expected)

    def test_settings_cannot_override_snapshot_or_resource_contract(self):
        from iceberg_tuning import reader_settings
        self.assertEqual(reader_settings({'input_format_parquet_max_block_size': '65536'}),
                         {'input_format_parquet_max_block_size': '65536'})
        for value in ({'max_threads': '3'}, {'iceberg_snapshot_id': '8'},
                      {'max_memory_usage': '0'}, {'use_query_cache': '1'},
                      {'input_format_parquet_use_native_reader_v3': '1'},
                      {'input_format_parquet_max_block_size': '-1'}, {'unknown': '1'}):
            with self.assertRaises(ValueError):
                reader_settings(value)

    def test_binding_rejects_unowned_names_and_metadata_before_ddl(self):
        from iceberg_layout import bind_fixture
        class Client:
            def raw(self, *args):
                raise AssertionError('Invalid binding must not reach the engine')
        document = {'metadata': {'location': 's3://warehouse/logs/owned', 'current-snapshot-id': 1},
                    'metadata-location': 's3://warehouse/logs/owned/metadata/v1.json'}
        with self.assertRaises(ValueError):
            bind_fixture(Client(), document, "x'", 'collection')
        for pointer in ('s3://other/data.json', 's3://warehouse/logs/owned/metadata/../../x',
                        's3://warehouse/logs/owned/metadata/x.json?secret'):
            with self.assertRaises(ValueError):
                bind_fixture(Client(), dict(document, **{'metadata-location': pointer}), 'table', 'collection')
        with self.assertRaises(ValueError):
            bind_fixture(Client(), dict(document, metadata=dict(document['metadata'], **{'current-snapshot-id': 0})), 'table', 'collection')

    def test_reader_settings_apply_only_to_iceberg_and_preserve_snapshot(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        from run_storage_comparison import timed
        from common import CASES_BY_NAME
        services = SimpleNamespace(iceberg_reader_settings={'input_format_parquet_max_block_size': '262144'},
                                   last_query_id='query')
        with patch('run_storage_comparison.execute', return_value=([], {'wall_ns': 1})):
            for tier in ('hot', 'elastic', 'pin', 'catalogue'):
                _, result = timed(services, CASES_BY_NAME['contains'],
                                  {'tier': tier, 'engine': 'rsigma_ch', 'compiled': {}}, {'snapshot': 42})
                if tier in ('pin', 'catalogue'):
                    self.assertEqual(services.query_settings,
                                     {'iceberg_snapshot_id': '42', 'input_format_parquet_max_block_size': '262144'})
                    self.assertEqual(result['snapshot'], 42)
                else:
                    self.assertEqual(services.query_settings, {})
                    self.assertIsNone(result['snapshot'])
