import unittest
from harness import Query, SemanticMismatch, measure, equivalent, classify


class HarnessTests(unittest.TestCase):
    def test_duplicate_or_missing_identity_is_not_equivalent(self):
        for actual in ([[1], [1]], [[1]], [[1], [3]]):
            with self.assertRaises(SemanticMismatch):
                equivalent(actual, [[1], [2]])

    def test_wrong_bucket_or_count_is_not_equivalent(self):
        with self.assertRaises(SemanticMismatch):
            equivalent([[20, 'alice', 2]], [[10, 'alice', 2]])
        with self.assertRaises(SemanticMismatch):
            equivalent([[10, 'alice', 3]], [[10, 'alice', 2]])

    def test_every_warmup_and_sample_is_checked(self):
        calls = []
        def execute(q):
            calls.append(q.sql)
            return ([[1]] if len(calls) < 5 else [[2]]), {'wall_ns': 10}
        with self.assertRaises(SemanticMismatch):
            measure(execute, {'before': Query('a'), 'after': Query('b')}, [[1]], 2, 3)
        self.assertEqual(len(calls), 5)

    def test_rotates_order_retains_settings_and_samples(self):
        calls = []
        def execute(q):
            calls.append(q.sql)
            return [[1]], {'wall_ns': 10}
        result = measure(execute, {'before': Query('a'), 'after': Query('b', {'max_threads': '1'})}, [[1]], 1, 3)
        self.assertEqual(calls, ['a','b','b','a','a','b','b','a'])
        self.assertEqual(len(result['samples']['before']), 3)
        self.assertEqual(result['queries']['after']['settings'], {'max_threads': '1'})

    def test_failed_sample_retains_route_phase_and_partial_evidence(self):
        from harness import failure_details
        calls=[]
        def execute(q):
            calls.append(q.sql)
            return ([[1]] if len(calls)<3 else [[99]]), {'wall_ns':10}
        with self.assertRaises(SemanticMismatch) as caught:
            measure(execute,{'before':Query('a'),'after':Query('b')},[[1]],0,3)
        details=failure_details(caught.exception)
        self.assertEqual(details['route'],'after')
        self.assertEqual(details['phase'],'sample')
        self.assertEqual(details['actual'],[[99]])
        self.assertEqual(len(details['partial']['samples']['before']),1)
        self.assertNotIn('summaries',details['partial'])

    def test_refuses_invalid_sample_counts(self):
        with self.assertRaises(ValueError):
            measure(lambda q: ([[1]], {}), {'a': Query('a')}, [[1]], 0, 0)

    def test_zero_or_raised_resource_caps_are_refused_before_network_access(self):
        from harness import Client
        for key,limit in [('max_threads',2),('max_memory_usage',1024**3),('max_execution_time',60),('max_query_size',1024**2)]:
            for value in (0,-1,limit+1):
                with self.assertRaises(ValueError):Client(None).raw('SELECT 1',{key:str(value)})

    def test_error_classification_does_not_hide_mismatch(self):
        self.assertEqual(classify(SemanticMismatch([[1]], [[2]])), 'semantic_mismatch')
        self.assertEqual(classify(ValueError('bad SQL')), 'engine_error')


if __name__ == '__main__':
    unittest.main()
