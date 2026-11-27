import importlib.util
import threading
import unittest
from contextlib import contextmanager


class CombinedTests(unittest.TestCase):
    def test_oracle_keeps_payload_overlap_and_excludes_other_tenant(self):
        from iceberg_combined import rows_for, oracle, rule_ids
        rows = rows_for(range(16))
        self.assertEqual(rows[7]['tenant'], 'b')
        self.assertEqual(rows[1]['ts'], '2023-11-14 22:13:21.000001')
        hits = oracle(0, 16)
        ids = rule_ids()
        self.assertEqual([r for rule, r in hits if rule == ids[0]],
                         [r for rule, r in hits if rule == ids[1]])
        self.assertFalse(any(rule == ids[2] for rule, _ in hits))
        self.assertTrue(all(row['tenant'] == 'a' for _, row in hits))
        self.assertTrue(all(set(row) == {'id', 'ts', 'tenant', 'E', 'wide', 'payload'} for _, row in hits))
        self.assertTrue(all(5 <= int(row['id']) < 9 for _, row in oracle(5, 9)))
        self.assertEqual(oracle(20, 20), [])

    def test_concurrent_jobs_are_bounded_and_all_results_are_retained(self):
        from iceberg_combined import concurrent_jobs
        lock = threading.Lock()
        overlap = threading.Barrier(2)
        active = peak = closed = 0
        @contextmanager
        def worker():
            nonlocal closed
            def execute(value):
                nonlocal active, peak
                with lock:
                    active += 1
                    peak = max(peak, active)
                overlap.wait(timeout=5)
                with lock:
                    active -= 1
                return value * 2
            try:
                yield execute
            finally:
                with lock:
                    closed += 1
        values, samples, elapsed = concurrent_jobs(list(range(8)), 2, worker)
        self.assertEqual(values, list(range(0, 16, 2)))
        self.assertEqual(peak, 2)
        self.assertEqual(closed, 2)
        self.assertEqual(len(samples), 8)
        self.assertTrue(all(s['completion_ns'] == s['queue_ns'] + s['service_ns'] for s in samples))
        self.assertGreater(elapsed, max(s['completion_ns'] for s in samples))

    def test_worker_error_is_not_replaced_by_success_or_leaked(self):
        from iceberg_combined import concurrent_jobs
        closed = []
        @contextmanager
        def worker():
            def execute(value):
                raise LookupError('fixture failure')
            try:
                yield execute
            finally:
                closed.append(True)
        with self.assertRaisesRegex(LookupError, 'fixture failure'):
            concurrent_jobs([1, 2], 2, worker)
        self.assertTrue(closed)
        for concurrency in [0, 5, True]:
            with self.assertRaises(ValueError):
                concurrent_jobs([1], concurrency, worker)

    def test_all_groupings_cover_same_mixed_catalog_and_bounds(self):
        from iceberg_combined import fixture_cases, rule_ids
        for size in [1, 16]:
            cases = fixture_cases(17, 529, size)
            ids = [line[4:] for case in cases for line in case['yaml'].splitlines() if line.startswith('id: ')]
            self.assertEqual(ids, rule_ids())
            self.assertEqual({c['to'] - c['from'] for c in cases}, {512_000_000})
            self.assertEqual({c['batch'] for c in cases}, {size > 1})

    def test_fractional_bounds_exclude_start_and_include_end_second(self):
        from iceberg_combined import oracle, fixture_cases, rule_ids, BASE_MICROS
        hits = oracle(1, 9, 2, 3)
        dense = [int(row['id']) for rule, row in hits if rule == rule_ids()[63]]
        self.assertNotIn(1, dense)
        self.assertIn(9, dense)
        case = fixture_cases(1, 9, 16, 2, 3)[0]
        self.assertEqual(case['from'], BASE_MICROS+1_000_002)
        self.assertEqual(case['to'], BASE_MICROS+9_000_003)

    def test_source_guards_retain_runner_caps_and_snapshot(self):
        from run_iceberg_combined import guard_settings
        settings = guard_settings(42)
        self.assertEqual(settings, {'max_threads': '1', 'max_memory_usage': '67108864',
            'max_execution_time': '1', 'max_result_rows': '65', 'result_overflow_mode': 'throw',
            'timeout_overflow_mode': 'throw', 'iceberg_snapshot_id': '42'})

    def test_read_pin_guard_refuses_identity_snapshot_and_metadata_drift(self):
        from iceberg_combined import verify_observation
        doc = {'metadata-location': 's3://b/t/metadata/v1.json', 'metadata': {
            'table-uuid': 'one', 'location': 's3://b/t', 'snapshots': [{'snapshot-id': 1}]}}
        verify_observation(doc, doc, True)
        import copy
        for field, value in [('table-uuid', 'two'), ('location', 's3://b/other'), ('snapshots', [])]:
            bad = copy.deepcopy(doc)
            bad['metadata'][field] = value
            with self.assertRaises(ValueError):
                verify_observation(bad, doc, True)
        bad = copy.deepcopy(doc)
        bad['metadata-location'] = 's3://b/t/metadata/v2.json'
        with self.assertRaises(ValueError):
            verify_observation(bad, doc, True)

    @unittest.skipUnless(importlib.util.find_spec('pyarrow'), 'optional pyarrow fixture dependency')
    def test_written_files_preserve_arrival_order_and_exact_statistics(self):
        import tempfile
        from pathlib import Path
        import pyarrow.parquet as pq
        from run_iceberg_combined import write_file
        from iceberg_combined import BASE_MICROS
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'part.parquet'
            record = write_file(path, [9, 1, 7, 0])
            table = pq.read_table(path)
            self.assertEqual(table['id'].to_pylist(), ['9', '1', '7', '0'])
            self.assertEqual(table['tenant'].to_pylist(), ['a', 'a', 'b', 'a'])
            self.assertEqual(table['ts'].cast('int64').to_pylist(),
                             [BASE_MICROS + i*1_000_000 + i%7 for i in [9, 1, 7, 0]])
            self.assertEqual(record['rows'], 4)
            self.assertEqual(record['row_groups'], 1)
            self.assertEqual(pq.read_metadata(path).row_group(0).column(1).statistics.null_count, 0)

    def test_counter_gate_rejects_missing_or_unexpected_metadata_work(self):
        import copy
        from run_iceberg_combined import qualify_counters
        report = {'profiles': {'active': {'executions': [{
            'route': 'pinned-batch16-c1', 'requests': [{'query_id': 'data', 'schema_query_id': 'schema'}]}]}}}
        counters = {'status': 'available', 'rows': [
            ['schema', 1, 6, 100, 1024, {}],
            ['data', 10, 4096, 10000, 2048, {'ParquetReadRowGroups': 1, 'EngineFileLikeReadFiles': 1, 'S3ReadRequestsCount': 2}]]}
        qualify_counters(report, counters)
        self.assertEqual(report['profiles']['active']['executions'][0]['physical']['files'], 1)
        for broken in [dict(counters, rows=counters['rows'][1:]),
                       dict(counters, rows=counters['rows'][:1])]:
            with self.assertRaises(ValueError):
                qualify_counters(report, broken)
        broken = copy.deepcopy(counters)
        broken['rows'][0][5]['DataLakeRestCatalogGetTableMetadata'] = 1
        with self.assertRaises(ValueError):
            qualify_counters(report, broken)

    def test_manifest_gate_refuses_missing_duplicate_files_and_inexact_statistics(self):
        from iceberg_combined import verify_metrics
        expected = {'file': {'rows': 8, 'lower_micros': 10, 'upper_micros': 20}}
        good = {'path': 'file', 'rows': 8, 'lower_micros': 10, 'upper_micros': 20,
                'null_count': 0}
        verify_metrics([good], expected)
        for metrics in [[], [good, good], [dict(good, path='other')], [dict(good, rows=7)],
                        [dict(good, lower_micros=None)], [dict(good, upper_micros=21)],
                        [dict(good, null_count=None)]]:
            with self.assertRaises(ValueError):
                verify_metrics(metrics, expected)

    def test_job_gate_detects_missing_or_duplicate_empty_rule(self):
        from iceberg_combined import verify_jobs, rule_ids
        ids = rule_ids()
        good = [(None, ids[i:i+16]) for i in range(0, 64, 16)]
        verify_jobs(good, 16)
        individual = [(None, [rule]) for rule in ids]
        verify_jobs(individual, 1)
        for broken, size in [(individual[:2]+individual[3:], 1),
                             (individual+[individual[2]], 1), (good+[good[0]], 16),
                             ([(None, ids[:2]+ids[3:16])]+good[1:], 16)]:
            with self.assertRaises(ValueError):
                verify_jobs(broken, size)

    def test_physical_gate_requires_exact_nonempty_column_inventory(self):
        from iceberg_combined import verify_physical
        pin = {'physical_uuid': 'uuid', 'engine_definition': 'IcebergS3(fixture)'}
        columns = [['id', 'String'], ['ts', "DateTime64(6,'UTC')"]]
        good = [['uuid', 'IcebergS3', pin['engine_definition'], *c] for c in columns]
        verify_physical(good, columns, pin)
        for broken in [[], good[:1], good[::-1], [['other', *good[0][1:]], good[1]]]:
            with self.assertRaises(ValueError):
                verify_physical(broken, columns, pin)

    def test_counters_distinguish_guard_cost_and_refuse_missing_io(self):
        from run_iceberg_combined import qualify_counters
        report = {'profiles': {'active': {'executions': [{
            'route': 'pinned-batch16-c1', 'requests': [{'query_id': 'data', 'schema_query_id': 'schema'}]}]}}}
        counters = {'status': 'available', 'rows': [
            ['schema', 7, 6, 100, 4096, {}],
            ['data', 10, 4096, 10000, 2048, {'ParquetReadRowGroups': 1, 'EngineFileLikeReadFiles': 1, 'S3ReadRequestsCount': 2}]]}
        qualify_counters(report, counters)
        physical = report['profiles']['active']['executions'][0]['physical']
        self.assertEqual(physical['guard_server_ms_sum'], 7)
        self.assertEqual(physical['select_server_ms_sum'], 10)
        self.assertEqual(physical['guard_query_memory_peak'], 4096)
        for event in ['EngineFileLikeReadFiles', 'S3ReadRequestsCount']:
            import copy
            bad = copy.deepcopy(counters)
            del bad['rows'][1][5][event]
            with self.assertRaises(ValueError):
                qualify_counters(report, bad)
        pruned = {'status': 'available', 'rows': [counters['rows'][0],
            ['data', 1, 0, 0, 1024, {'IcebergMinMaxIndexPrunedFiles': 16}]]}
        qualify_counters(report, pruned)
        self.assertEqual(report['profiles']['active']['executions'][0]['physical']['files'], 0)
