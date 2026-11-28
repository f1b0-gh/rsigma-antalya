import importlib.util
import unittest


class StorageComparisonTests(unittest.TestCase):
    def test_reference_execution_refusal_cannot_hide_required_route_failure(self):
        from unittest.mock import patch
        from run_storage_comparison import admit_routes
        from harness import EngineError
        from common import CASES_BY_NAME
        case = CASES_BY_NAME['count']
        routes = {name: {'name': name} for name in ('hot', 'catalogue', 'pin', 'pysigma_esql', 'pysigma_ch')}
        def execute(_services, _case, route, _source):
            if route['name'] == 'pysigma_ch':
                raise EngineError('Unknown correlation_bucket')
            return [], {}
        refusals = {}
        with patch('run_storage_comparison.timed', side_effect=execute):
            admitted = admit_routes(None, case, 'count', routes, {}, [], refusals)
        self.assertNotIn('pysigma_ch', admitted)
        self.assertEqual(refusals['pysigma_ch']['status'], 'execution_error')
        with patch('run_storage_comparison.timed', side_effect=EngineError('required failed')):
            with self.assertRaises(EngineError):
                admit_routes(None, case, 'count', routes, {}, [], {})

    def test_compilation_binds_source_and_cardinality_without_sql_rewriting(self):
        from storage_comparison import compilation_request
        from common import CASES_BY_NAME
        exact = compilation_request(CASES_BY_NAME['distinct'], 'exp_ice', 'logs.bench', 'exact')
        approximate = compilation_request(CASES_BY_NAME['distinct'], 'default', 'cold_pinned', 'hll')
        self.assertEqual(exact['options']['table'], 'logs.bench')
        self.assertEqual(exact['options']['database'], 'exp_ice')
        self.assertEqual(exact['options']['distinct_mode'], 'exact')
        self.assertEqual(approximate['options']['distinct_mode'], 'hll')
        self.assertEqual(approximate['scalar_schema']['Value'], 'Int64')
        with self.assertRaises(ValueError):
            compilation_request(CASES_BY_NAME['distinct'], 'default', 'x', 'unknown')

    def test_generated_count_and_row_gate_share_the_bound_snapshot(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        from common import CASES_BY_NAME
        from run_storage_comparison import timed

        route = {'tier': 'pin', 'engine': 'rsigma_ch', 'compiled': {'queries': ['row_query']},
                 'count_query': {'queries': ['count_query'], 'result_shape': 'detection_count'}}
        service = SimpleNamespace(last_query_id='checked', ch_query=Mock(side_effect=[
            '{"data":[{"matches":4}]}', '{"data":[{"id":0},{"id":1},{"id":3},{"id":6}]}']))
        count, sample = timed(service, CASES_BY_NAME['contains'], route, {'snapshot': 42})
        self.assertEqual((count, sample['snapshot']), (4, 42))
        self.assertEqual(service.ch_query.call_args.args, ('count_query FORMAT JSON',))
        self.assertEqual(service.query_settings['iceberg_snapshot_id'], '42')
        ids, _ = timed(service, CASES_BY_NAME['contains'], route, {'snapshot': 42}, identities=True)
        self.assertEqual(ids, [0, 1, 3, 6])
        self.assertIn('SELECT id FROM (row_query) ORDER BY id', service.ch_query.call_args.args[0])

    def test_exact_and_approximate_reference_contracts_are_separate(self):
        from storage_comparison import reference_contract
        self.assertTrue(reference_contract('contains', 'pysigma_lucene'))
        self.assertTrue(reference_contract('count', 'pysigma_esql'))
        self.assertTrue(reference_contract('distinct_hll', 'pysigma_esql'))
        self.assertFalse(reference_contract('distinct_exact', 'pysigma_esql'))
        self.assertFalse(reference_contract('distinct_hll', 'pysigma_lucene'))

    def test_manifest_requires_all_files_exact_rows_bounds_and_null_counts(self):
        from storage_comparison import verify_manifest
        schema = {'fields': [{'id': 2, 'name': '@timestamp', 'type': 'timestamptz'}]}
        encode = lambda value: value.to_bytes(8, 'little', signed=True).hex()
        row = [1, 's3://warehouse/staging/a.parquet', 8, [[2, encode(100_000_000)]],
               [[2, encode(107_000_000)]], [[2, 0]]]
        expected = {row[1]: {'rows': 8, 'lower_micros': 100_000_000, 'upper_micros': 107_000_000}}
        verify_manifest(schema, [row], expected)
        for rows in [[], [row, row], [row[:2]+[7]+row[3:]], [row[:5]+[[]]]]:
            with self.assertRaises(ValueError):
                verify_manifest(schema, rows, expected)

    def test_counters_require_every_sample_and_correct_storage_and_snapshot(self):
        from storage_comparison import verify_counters
        samples = [{'query_id': 'hot', 'tier': 'hot', 'snapshot': None},
                   {'query_id': 'cold', 'tier': 'pin', 'snapshot': 42}]
        counters = {'status': 'available', 'rows': [
            ['hot', 10, 8, 100, 1024, {'SelectedMarks': 1}],
            ['cold', 20, 8, 100, 1024, {'ParquetReadRowGroups': 1, 'EngineFileLikeReadFiles': 1,
                                      'S3ReadRequestsCount': 2}]]}
        verify_counters(counters, samples)
        for missing in [[], counters['rows'][:1]]:
            with self.assertRaises(ValueError):
                verify_counters(dict(counters, rows=missing), samples)
        with self.assertRaises(ValueError):
            verify_counters(counters, [dict(samples[1], snapshot=None)])

    @unittest.skipUnless(importlib.util.find_spec('pyarrow'), 'optional pyarrow fixture dependency')
    def test_parquet_preserves_all_fixture_fields_and_timestamp_units(self):
        import tempfile
        from pathlib import Path
        import pyarrow.parquet as pq
        from cases import event
        from storage_comparison import write_fixture
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'test.parquet'
            record = write_fixture(path, list(range(8)))
            rows = pq.read_table(path).to_pylist()
            self.assertEqual(record['rows'], 8)
            for index, row in enumerate(rows):
                source = event(index)
                timestamp = row.pop('@timestamp')
                self.assertEqual(int(timestamp.timestamp()*1_000_000), 100_000_000+index*1_000_000)
                source.pop('@timestamp')
                self.assertEqual(row, source)
