"""Versioned identity and receipt contracts, independent of S3 dependencies."""

import copy
import unittest

import contracts
from compare import ExperimentError


def binding():
    work = contracts.make_work(
        b'{"source_id":"one"}\n', "fixture-json/1", b"rule bytes", {"stage": "json-array"},
        {"clock": "event_time", "field": "timestamp", "unit": "unix_seconds",
         "start": 10, "end": 20, "bounds": "closed"},
    )
    return contracts.make_binding(work, "artifact", "batch-one", b'[{"source_id":"one"}]')


class ContractTests(unittest.TestCase):
    def test_input_and_output_hashes_are_separate(self):
        value = binding()
        self.assertNotEqual(value["work"]["input_sha256"], value["output_sha256"])

    def test_identity_changes_for_stage_rules_plan_input_or_window(self):
        original = binding()
        old_id = contracts.work_id(original["work"])
        for field, changed in (("stage_version", "fixture-json/2"),
                               ("rules_sha256", "1" * 64), ("plan_sha256", "2" * 64),
                               ("input_sha256", "3" * 64),
                               ("window", dict(original["work"]["window"], end=21))):
            with self.subTest(field=field):
                work = dict(original["work"], **{field: changed})
                self.assertNotEqual(contracts.work_id(work), old_id)

    def test_output_drift_keeps_effect_identity_but_changes_expected_hash(self):
        original = binding()
        changed = contracts.make_binding(original["work"], "artifact", "batch-one", b"changed")
        self.assertEqual(contracts.effect_id(original), contracts.effect_id(changed))
        self.assertNotEqual(original["output_sha256"], changed["output_sha256"])

    def test_unknown_schema_attempt_fields_and_open_window_are_refused(self):
        for mutation in (lambda work: work.update(format="rsigma-work/2"),
                         lambda work: work.update(attempt="retry-2"),
                         lambda work: work["window"].update(bounds="half-open"),
                         lambda work: work["window"].update(start=True)):
            value = copy.deepcopy(binding())
            mutation(value["work"])
            with self.assertRaises(ExperimentError):
                contracts.validate_binding(value)

    def test_effect_role_and_logical_output_are_part_of_identity(self):
        original = binding()
        for role, logical in (("alert", "batch-one"), ("artifact", "batch-two")):
            changed = contracts.make_binding(original["work"], role, logical, b"output")
            self.assertNotEqual(contracts.effect_id(original), contracts.effect_id(changed))

    def test_same_output_cannot_be_reused_under_different_rule_identity(self):
        original = binding()
        payload = b'[{"source_id":"one"}]'
        other_work = dict(original["work"], rules_sha256="e" * 64)
        other = contracts.make_binding(other_work, "artifact", "batch-one", payload)
        retained = {"param": {"data": contracts.canonical(original).decode("ascii")}}
        with self.assertRaises(ExperimentError):
            contracts.verify_task_binding(retained, other, payload)

    def test_receipt_location_is_bound_to_effect_and_scenario_prefix(self):
        value = binding()
        key = contracts.effect_key(value, "stage/")
        receipt = contracts.make_receipt(value, "bucket", key)
        self.assertEqual(contracts.receipt_key(receipt, value, "stage/", "idempotent"), key)
        with self.assertRaises(ExperimentError):
            contracts.receipt_key(receipt, value, "other/", "idempotent")

    def test_receipt_rejects_other_rule_identity_same_output_or_location(self):
        original = binding()
        receipt = contracts.make_receipt(original, "bucket", "effect.json")
        contracts.verify_receipt(receipt, original, "bucket", "effect.json")
        for field, value in (("work_id", "4" * 64), ("effect_id", "5" * 64),
                             ("output_sha256", "6" * 64), ("bucket", "elsewhere"),
                             ("format", "rsigma-receipt/2")):
            with self.subTest(field=field), self.assertRaises(ExperimentError):
                contracts.verify_receipt(dict(receipt, **{field: value}), original, "bucket", "effect.json")

    def test_ack_state_distinguishes_unexecuted_committed_completed_and_lost(self):
        for state, count, expected in (
            ("pending", 0, "unexecuted_or_unconfirmed"),
            ("pending", 1, "effect_committed_completion_pending"),
            ("resolved", 1, "already_completed"),
            ("resolved", 0, "inconsistent_lost"),
            ("resolved", 2, "repeated"),
        ):
            with self.subTest(state=state, count=count):
                self.assertEqual(contracts.recovery_state(state, count), expected)


if __name__ == "__main__":
    unittest.main()
