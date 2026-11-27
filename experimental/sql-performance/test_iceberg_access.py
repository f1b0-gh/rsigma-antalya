import unittest


class FileMetricsTests(unittest.TestCase):
    def test_timestamp_metrics_preserve_signed_bounds_and_missing_null_counts(self):
        from iceberg_access import timestamp_metrics
        schema = {'fields': [{'id': 7, 'name': 'ts', 'type': 'timestamptz', 'required': True}]}
        hx = lambda value: value.to_bytes(8, 'little', signed=True).hex()
        entries = [[1, 's3://warehouse/a.parquet', 3, [[7, hx(-30)]], [[7, hx(-10)]], []],
                   [1, 's3://warehouse/b.parquet', 3, [[7, hx(10)]], [[7, hx(30)]], [{'key':7,'value':0}]],
                   [1, 's3://warehouse/c.parquet', 3, [], [], []]]
        result = timestamp_metrics(schema, entries, -5, 5)
        self.assertEqual([r['bounds_exclude_window'] for r in result], [True, True, False])
        self.assertEqual([r['zero_null_count'] for r in result], [False, True, False])
        self.assertEqual(result[0]['lower_micros'], -30)
        self.assertIsNone(result[0]['null_count'])

    def test_malformed_duplicate_or_inverted_timestamp_bounds_are_refused(self):
        from iceberg_access import timestamp_metrics
        schema = {'fields': [{'id': 2, 'name': 'ts', 'type': 'timestamptz'}]}
        hx = lambda value: value.to_bytes(8, 'little', signed=True).hex()
        for lower, upper in [([[2, '00']], [[2, hx(3)]]),
                             ([[2, hx(4)]], [[2, hx(3)]]),
                             ([[2, hx(1)], [2, hx(2)]], [[2, hx(3)]])]:
            with self.assertRaises(ValueError):
                timestamp_metrics(schema, [[1, 's3://warehouse/a', 3, lower, upper, []]], 0, 10)


class SharedScanTests(unittest.TestCase):
    def test_shared_scan_retains_exact_source_guard_and_rejects_different_sources(self):
        from iceberg_access import shared_detections
        from harness import Query
        prefix = "WITH __rsigma_input AS (SELECT throwIf(bad, 'conflict') AS guard) "
        q1 = Query(prefix + 'SELECT * FROM (SELECT * FROM __rsigma_input WHERE E=1)', {'param_rsigma_tenant':'a'})
        q2 = Query(prefix + 'SELECT * FROM (SELECT * FROM __rsigma_input WHERE E=2)', {'param_rsigma_tenant':'a'})
        result = shared_detections([('one',q1),('two',q2)])
        self.assertEqual(result.sql.count(prefix),1)
        self.assertIn("throwIf(bad, 'conflict')",result.sql)
        with self.assertRaises(ValueError):
            shared_detections([('one',q1),('two',Query(q2.sql,{'param_rsigma_tenant':'b'}))])
        with self.assertRaises(ValueError):
            shared_detections([('one',q1),('two',Query(q2.sql.replace("'conflict'","'different source'"),q2.settings))])


class CounterTests(unittest.TestCase):
    def test_pipeline_requires_physical_activity_for_each_tier_and_stage(self):
        from iceberg_access import require_pipeline_counters
        valid = {'status': 'available', 'rows': [
            ['cold-stage1', 1, 8, 10, 10, {'ParquetReadRowGroups': 1}],
            ['cold-stage2', 1, 1, 10, 10, {'ParquetReadRowGroups': 1}],
            ['hot', 1, 8, 10, 10, {'SelectedMarks': 1}]]}
        ids = {'cold': ['cold-stage1', 'cold-stage2'], 'hot': ['hot']}
        require_pipeline_counters(valid, ids)
        for index in range(3):
            wrong_tier = {'SelectedMarks': 1} if index < 2 else {'ParquetReadRowGroups': 1}
            for events in ({}, {'Query': 1}, {'SelectedMarks': -1},
                           {'SelectedMarks': True}, {'ParquetReadRowGroups': -1}, wrong_tier):
                invalid = {'status': 'available', 'rows': [list(row) for row in valid['rows']]}
                invalid['rows'][index][5] = events
                with self.assertRaises(ValueError):
                    require_pipeline_counters(invalid, ids)
            with self.assertRaises(ValueError):
                require_pipeline_counters({'status': 'available', 'rows': valid['rows'][:index]+valid['rows'][index+1:]}, ids)

    def test_file_pruning_counts_as_physical_activity_but_empty_maps_do_not(self):
        from iceberg_access import require_access_counters
        require_access_counters({'status':'available','rows':[['q',1,0,0,0,{'IcebergMinMaxIndexPrunedFiles':4}]]},['q'])
        for events in ({},{'Query':1},{'ParquetReadRowGroups':-1}):
            with self.assertRaises(ValueError):
                require_access_counters({'status':'available','rows':[['q',1,0,0,0,events]]},['q'])
        with self.assertRaises(ValueError):
            require_access_counters({'status':'available','rows':[]},['q'])
