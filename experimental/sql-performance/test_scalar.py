import unittest
from scalar import Profile, integer_comparison, all_equal, any_equal, interval, negate
from harness import UnsupportedProfile


class ScalarTests(unittest.TestCase):
    def test_distinct_all_is_false_only_for_scalar_integer(self):
        p = Profile('Value', 'Int64')
        self.assertEqual(all_equal(p, [2,4]), '0')
        self.assertEqual(all_equal(p, [2,2]), '(`Value` = 2)')
        for ty in ['Array(Int64)', 'Float64', 'String', 'Dynamic']:
            with self.assertRaises(UnsupportedProfile):
                all_equal(Profile('Value', ty), [2,4])

    def test_range_redundancy_and_empty_bounds(self):
        p = Profile('Value', 'Int64')
        self.assertEqual(interval(p, [('>=',0),('>',3)]), '(`Value` >= 4)')
        self.assertEqual(interval(p, [('>=',4),('<',4)]), '0')

    def test_integer_endpoints_do_not_wrap(self):
        p = Profile('Value', 'Int64')
        self.assertEqual(integer_comparison(p,'>',2**63-1), '0')
        self.assertEqual(integer_comparison(p,'<',-2**63), '0')
        self.assertEqual(integer_comparison(p,'>=',-2**63), '1')
        self.assertEqual(integer_comparison(p,'=',2**64-1), '0')
        self.assertEqual(integer_comparison(Profile('Value','UInt64'),'>=',-1), '1')

    def test_mixed_list_keeps_float_intent_and_rejects_rounding_domain(self):
        self.assertEqual(any_equal(Profile('Value','Int64'), [2,4.0]), '(`Value` IN (2, 4))')
        with self.assertRaises(UnsupportedProfile):
            any_equal(Profile('Value','Int64'), [float(2**53)])

    def test_null_and_negation_use_two_valued_predicates(self):
        p = Profile('null','Nullable(Int64)')
        self.assertEqual(integer_comparison(p,'>=',-2**63), 'isNotNull(`null`)')
        self.assertEqual(negate(integer_comparison(p,'=',2)), 'NOT (ifNull((`null` = 2), 0))')

    def test_invalid_operator_and_unproved_types_refused(self):
        for op in ['DROP TABLE', '==']:
            with self.assertRaises(UnsupportedProfile):
                integer_comparison(Profile('Value','Int64'),op,4)
        with self.assertRaises(UnsupportedProfile):
            integer_comparison(Profile('Value','Int128'),'>=',4)

    def test_literal_identifier_is_escaped(self):
        self.assertEqual(integer_comparison(Profile('a`b','Int64'),'>=',4), '(`a\\`b` >= 4)')


if __name__ == '__main__':
    unittest.main()
