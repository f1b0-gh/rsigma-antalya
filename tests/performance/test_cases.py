"""Accounting invariants independent of compiler output."""

import unittest
from cases import CASES, BASE, event, expected


class Cases(unittest.TestCase):
    def test_unique_occurrences_survive_identical_payloads(self):
        rows = [event(i) for i in range(16)]
        self.assertEqual(len({r["id"] for r in rows}), 16)
        self.assertEqual(rows[0]["E"], rows[8]["E"])

    def test_scaled_oracles_keep_partial_last_blocks(self):
        case = next(c for c in CASES if c.name == "contains")
        self.assertEqual(expected(case, 8), 4)
        self.assertEqual(expected(case, 9), 5)
        self.assertEqual(expected(case, 2049), 1025)

    def test_count_and_distinct_have_different_oracles(self):
        count = next(c for c in CASES if c.name == "count")
        distinct = next(c for c in CASES if c.name == "distinct")
        self.assertEqual(
            expected(count, 8),
            [(100_000_000, "alice-0", 3), (100_000_000, "carol-0", 1)],
        )
        self.assertEqual(
            expected(distinct, 8),
            [(100_000_000, "alice-0", 2), (100_000_000, "carol-0", 1)],
        )

    def test_numeric_comparison_variants_have_independent_oracles(self):
        by_name = {case.name: case for case in CASES}
        for name, ids in {
            "numeric_float": (2, 6),
            "numeric_list": (0, 1, 3),
            "numeric_mixed_list": (0, 1, 3),
            "numeric_negated_list": (2, 4, 5, 6, 7),
            "numeric_all_list": (),
        }.items():
            with self.subTest(name=name):
                self.assertIn(name, by_name)
                self.assertEqual(by_name[name].ids, ids)
                self.assertEqual(expected(by_name[name], 16), len(ids) * 2)

    def test_original_null_empty_and_case_survive(self):
        self.assertIsNone(BASE[0]["Optional"])
        self.assertEqual(BASE[1]["Optional"], "")
        self.assertEqual(BASE[1]["E"], "ATTACK")
        self.assertEqual(BASE[5]["Tags"], ["RED"])


if __name__ == "__main__":
    unittest.main()
