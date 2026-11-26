"""Hot audit measurements must not admit incorrect or duplicate evidence."""

import sys
import unittest
from pathlib import Path
from unittest.mock import patch
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests/performance"))
from execution import SemanticMismatch
from hot_profile import measure, ProfiledServices


class HotMeasurementTests(unittest.TestCase):
    def test_failed_diagnostic_collection_preserves_original_failure(self):
        def unavailable():
            raise RuntimeError("query log unavailable")

        service = SimpleNamespace(
            requests=[{"query_id": "already-executed"}], counters=unavailable
        )
        record = {}
        with self.assertRaisesRegex(ValueError, "original mismatch"):
            with ProfiledServices.diagnostics(service, record):
                raise ValueError("original mismatch")
        self.assertEqual(record["http_requests"], service.requests)
        self.assertEqual(record["query_counters"]["status"], "unavailable")
        with self.assertRaisesRegex(RuntimeError, "query log unavailable"):
            with ProfiledServices.diagnostics(service, {}):
                pass

    def test_partial_counters_collected_while_service_is_available(self):
        record = {}
        service = SimpleNamespace(
            requests=[], counters=lambda: {"rows": ["finished-query"]}
        )
        with self.assertRaises(ValueError):
            with ProfiledServices.diagnostics(service, record):
                raise ValueError("late diagnostic failed")
        self.assertEqual(record["query_counters"], {"rows": ["finished-query"]})

    def test_identical_sql_shares_samples_but_settings_do_not(self):
        queries = {
            "first": ("rsigma_ch", {"queries": ["SELECT 1"]}),
            "same": ("native_ch", {"queries": ["SELECT 1"]}),
            "different": (
                "rsigma_ch",
                {"queries": ["SELECT 1"], "settings": [("max_threads", "1")]},
            ),
        }
        with patch(
            "hot_profile.traced_execute", return_value=(1, {"wall_ns": 10})
        ) as execute:
            result = measure(None, None, queries, 1, 1, 2)
        self.assertEqual(execute.call_count, 6)
        self.assertEqual(result["aliases"], {"same": "first"})
        self.assertEqual(
            result["order"],
            [["first", "different"], ["different", "first"], ["first", "different"]],
        )
        self.assertEqual(len(result["samples"]["first"]), 2)

    def test_every_result_is_checked_and_failure_retains_partial_evidence(self):
        query = {"a": ("rsigma_ch", {"queries": ["SELECT 1"]})}
        for bad_index in (0, 1, 2):
            responses = [(1, {"wall_ns": 10})] * 3
            responses[bad_index] = (2, {"wall_ns": 10})
            with (
                self.subTest(bad_index=bad_index),
                patch("hot_profile.traced_execute", side_effect=responses),
            ):
                with self.assertRaises(SemanticMismatch) as caught:
                    measure(None, None, query, 1, 1, 2)
                evidence = caught.exception.measurement
                self.assertEqual(evidence["iteration"], bad_index)
                self.assertEqual(
                    evidence["phase"], "warmup" if bad_index == 0 else "sample"
                )
                self.assertEqual(len(evidence["samples"]["a"]), max(0, bad_index - 1))

    def test_empty_or_invalid_sampling_is_refused(self):
        query = {"a": ("rsigma_ch", {"queries": ["SELECT 1"]})}
        for queries, warmups, repeats in (({}, 0, 1), (query, -1, 1), (query, 0, 0)):
            with self.assertRaises(ValueError):
                measure(None, None, queries, 1, warmups, repeats)


if __name__ == "__main__":
    unittest.main()
