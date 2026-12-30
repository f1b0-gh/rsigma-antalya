"""Exercise the installed pySigma backends with the benchmark mapping."""

import unittest

from cases import CASES
from conversion import python_conversion


class BackendConversion(unittest.TestCase):
    def test_substring_query_targets_the_configured_fields(self):
        rule = next(case for case in CASES if case.name == "contains").rule()
        (clickhouse,) = python_conversion("pysigma_ch", rule)
        (esql,) = python_conversion("pysigma_esql", rule)
        (lucene,) = python_conversion("pysigma_lucene", rule)
        self.assertIn("FROM events", clickhouse)
        self.assertIn("%attack%", clickhouse)
        self.assertIn("rsigma-bench", esql)
        self.assertIn("E.caseless", esql)
        term = lucene["query"]["bool"]["must"][0]["query_string"]["query"]
        self.assertEqual(term, "E.caseless:*attack*")
