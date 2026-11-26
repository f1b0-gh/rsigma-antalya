"""Independent checks for the comparison boundary, not for engine internals."""
import copy
import unittest

from contract import ContractError, compare_rows, project


class ProjectionTests(unittest.TestCase):
    def setUp(self):
        self.event = {
            "occurrence": "source:0", "ordinal": 0, "status": "accepted",
            "profile": "sysmon/10", "issues": [],
            "fields": {"@timestamp": "2026-11-25T10:00:00.000000000Z",
                       "event": {"code": "10"}, "host": {"name": "ws"},
                       "process": {"executable": "C:/Windows/tool.exe"},
                       "ecspect": {"target": {"sysmon_process_access": {"target_executable": "C:/Windows/lsass.exe"}}}},
            "raw": {"TargetImage": r"C:\Windows\lsass.exe", "private_label": "not-input"},
        }

    def test_preserves_nested_payload_and_identity_without_raw_or_flat_aliases(self):
        events, counts = project([self.event])
        expected=copy.deepcopy(self.event["fields"])
        expected.update(event_id="source:0",timestamp=1795600800)
        self.assertEqual(events, [expected])
        self.assertNotIn("raw",events[0])
        self.assertNotIn("code",events[0])
        events[0]["host"]["name"]="mutated"
        self.assertEqual(self.event["fields"]["host"]["name"],"ws")
        self.assertEqual(counts, {"accepted": 1, "rejected": 0, "unsupported": 0})
        self.assertEqual(self.event["raw"]["TargetImage"], r"C:\Windows\lsass.exe")

    def test_unsupported_and_rejected_are_accounted_not_detected(self):
        unknown = dict(self.event, occurrence="source:1", ordinal=1, status="unsupported", fields={})
        invalid = dict(self.event, occurrence="source:2", ordinal=2, status="rejected", fields={})
        events, counts = project([self.event, unknown, invalid])
        self.assertEqual(len(events), 1)
        self.assertEqual(counts, {"accepted": 1, "rejected": 1, "unsupported": 1})

    def test_duplicate_source_identity_is_not_silently_deduplicated(self):
        with self.assertRaises(ContractError):
            project([self.event, self.event])

    def test_fractional_event_time_is_refused_in_whole_second_test_profile(self):
        self.event["fields"]["@timestamp"] = "2026-11-25T10:00:00.000000001Z"
        with self.assertRaises(ContractError):
            project([self.event])

    def test_missing_or_malformed_fields_fail_instead_of_empty_success(self):
        for key in ("@timestamp", "event", "host"):
            event = copy.deepcopy(self.event)
            del event["fields"][key]
            with self.subTest(key=key), self.assertRaises(ContractError):
                project([event])
        for status in ("unknown", None):
            with self.subTest(status=status), self.assertRaises(ContractError):
                project([dict(self.event, status=status)])


    def test_flat_aliases_nulls_and_transport_collisions_are_refused(self):
        for key,value in [("event.code","10"),("event_id","shadow"),("timestamp",10),("host",None), ("process",{})]:
            event=copy.deepcopy(self.event)
            event["fields"][key]=value
            with self.subTest(key=key), self.assertRaises(ContractError):
                project([event])
        event=copy.deepcopy(self.event)
        event["fields"]["event"]["code"]=10
        with self.assertRaises(ContractError): project([event])
        event=copy.deepcopy(self.event)
        event["fields"]["process"]["extra.path"]="ambiguous"
        with self.assertRaises(ContractError): project([event])

class ComparisonTests(unittest.TestCase):
    def test_order_is_irrelevant_but_duplicate_multiplicity_is_retained(self):
        self.assertEqual(compare_rows([{"id": "b"}, {"id": "a"}], [{"id": "a"}, {"id": "b"}]),
                         {"matched": True, "missing": [], "extra": []})
        self.assertEqual(compare_rows([{"id": "a"}, {"id": "a"}], [{"id": "a"}]),
                         {"matched": False, "missing": [], "extra": [{"id": "a"}]})

    def test_missing_expected_hit_cannot_pass(self):
        self.assertEqual(compare_rows([], [{"id": "a"}]),
                         {"matched": False, "missing": [{"id": "a"}], "extra": []})

    def test_numeric_and_string_values_do_not_compare_equal(self):
        self.assertFalse(compare_rows([{"value": "2"}], [{"value": 2}])["matched"])


if __name__ == "__main__":
    unittest.main()
