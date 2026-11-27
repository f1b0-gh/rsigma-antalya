import unittest
import common
from run_shared_correlations import MEMBERS, queries, split_members


class SharedCorrelationContracts(unittest.TestCase):
    def test_every_route_forwards_semantic_and_snapshot_settings(self):
        settings = [('precise_float_parsing', '1'), ('optimize_group_by_function_keys', '0'),
                    ('optimize_and_compare_chain', '0')]
        compiled = {key: dict(queries=['SELECT 1'], settings=settings) for key in MEMBERS}
        separate, shared = queries(compiled, dict(sql='SELECT 2', settings=settings),
                                   {'iceberg_snapshot_id': '91'})
        for query in [*separate.values(), shared]:
            self.assertEqual(query.settings, dict(settings, iceberg_snapshot_id='91'))

    def test_members_keep_duplicates_and_empty_results_for_oracle_admission(self):
        rows = [[-10, '', 'count', 2], [-10, '', 'distinct_exact', 1], [-10, '', 'count', 2]]
        self.assertEqual(split_members(rows), {
            'count': [[-10, '', 2], [-10, '', 2]], 'distinct_exact': [[-10, '', 1]], 'distinct_hll': []})
        with self.assertRaises(ValueError):
            split_members([[0, 'a', 'unexpected', 3]])
