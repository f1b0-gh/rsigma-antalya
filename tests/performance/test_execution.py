import json
import unittest
from unittest.mock import Mock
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

    def test_generated_count_is_executed_directly_with_its_own_settings(self):
        case = next(c for c in CASES if c.name == "contains")
        query = "SELECT countIf(predicate) AS matches FROM events"
        compiled = {"queries": [query], "result_shape": "detection_count",
                    "settings": [("precise_float_parsing", "1")]}
        for value in (0, 4, "4", str(2**64 - 1)):
            with self.subTest(value=value):
                service = Mock()
                service.ch_query.return_value = json.dumps({"data": [{"matches": value}]})
                self.assertEqual(execute(service, case, "rsigma_ch", compiled)[0], int(value))
                service.ch_query.assert_called_once_with(query + " SETTINGS precise_float_parsing=1 FORMAT JSON")

    def test_count_refuses_wrong_shapes_and_unsupported_consumers(self):
        from conversion import detection_count_pipeline
        from execution import detection_count
        for rows in ([], [{"matches": 1}, {"matches": 1}], [{"id": 1}], [{"matches": 1, "id": 0}]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                detection_count(rows)
        for value in (-1, True, None, "", "1.5", " 0", "1e3", 1.0, 2**64, str(2**64)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                detection_count([{"matches": value}])
        detection = next(c for c in CASES if c.name == "contains")
        correlation = next(c for c in CASES if c.name == "count")
        scalar = {"queries": ["scalar"], "result_shape": "detection_count"}
        for case, route in ((correlation, "rsigma_ch"), (detection, "pysigma_ch")):
            with self.subTest(case=case, route=route), self.assertRaises(ValueError):
                detection_count_pipeline(case, route)
            with self.assertRaises(ValueError):
                execute(None, case, route, scalar)
        with self.assertRaises(ValueError):
            execute(None, detection, "rsigma_ch", scalar, identities=True)
        with self.assertRaises(ValueError):
            execute(None, detection, "rsigma_ch", dict(scalar, queries=["one", "two"]))

    def test_zero_match_is_an_exact_result(self):
        admit([], [])
        admit(0, 0)


if __name__ == "__main__":
    unittest.main()
