import unittest
from execution import admit, execute, SemanticMismatch
from cases import CASES


class Admission(unittest.TestCase):
    def test_same_count_cannot_hide_wrong_identities(self):
        with self.assertRaises(SemanticMismatch):
            admit([1, 2], [0, 1])

    def test_duplicate_bucket_rows_cannot_collapse_to_global_count(self):
        with self.assertRaises(SemanticMismatch):
            admit([("a", 4)], [("a", 1), ("a", 3)])

    def test_bucket_identity_cannot_shift_with_same_counts(self):
        with self.assertRaises(SemanticMismatch):
            admit([(90_000_000, "a", 1)], [(100_000_000, "a", 1)])

    def test_esql_count_has_explicit_final_output_limit(self):
        class Service:
            def es_request(inner, method, path, body):
                self.assertTrue(
                    body["query"].endswith(" | stats matches=count(*) | limit 1")
                )
                return {"columns": [{"name": "matches"}], "values": [[4]]}

        case = next(c for c in CASES if c.name == "contains")
        actual, _ = execute(
            Service(),
            case,
            "pysigma_esql",
            {"queries": ['from events | where E like "*attack*"']},
        )
        self.assertEqual(actual, 4)

    def test_zero_match_is_an_exact_result(self):
        admit([], [])
        admit(0, 0)


if __name__ == "__main__":
    unittest.main()
