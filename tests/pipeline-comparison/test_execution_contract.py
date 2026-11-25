"""Operational comparison refuses ambiguous identity and declares clock policy."""
import unittest
from contract import ContractError, DeliveryLedger, canonical_json, execution_contract


class ExecutionContractTests(unittest.TestCase):
    def event(self, stamp=10, identity='object:0', code='10'):
        return {'event_id': identity, 'timestamp': stamp, 'code': code, 'host': 'fixture'}

    def test_identity_binds_payload_across_retries(self):
        ledger = DeliveryLedger()
        first = ledger.admit(self.event(), 10)
        replay = ledger.admit(dict(reversed(list(self.event().items()))), 10)
        self.assertEqual(first['disposition'], 'new')
        self.assertEqual(replay['disposition'], 'exact_retransmission')
        self.assertEqual(first['payload_sha256'], replay['payload_sha256'])
        self.assertTrue(first['snapshot_parity_eligible'])
        self.assertFalse(replay['snapshot_parity_eligible'])
        self.assertFalse(ledger.admit(self.event(11, 'object:1'), 11)['snapshot_parity_eligible'])
        self.assertEqual(canonical_json(self.event()),
                         canonical_json(dict(reversed(list(self.event().items())))))
        with self.assertRaises(ContractError):
            ledger.admit(self.event(code='1'), 11)
        self.assertEqual(ledger.admit(self.event(), 11)['disposition'], 'exact_retransmission')

    def test_parity_profile_refuses_out_of_order_before_mutating_state(self):
        ledger = DeliveryLedger(profile='ordered')
        ledger.admit(self.event(), 10)
        with self.assertRaises(ContractError):
            ledger.admit(self.event(5, 'object:1'), 10)
        self.assertEqual(ledger.admit(self.event(11, 'object:1'), 11)['disposition'], 'new')

    def test_exploration_records_late_delivery_without_claiming_parity(self):
        ledger = DeliveryLedger(profile='exploratory')
        ledger.admit(self.event(), 10)
        decision = ledger.admit(self.event(0, 'object:1'), 10)
        self.assertEqual(decision['lateness_seconds'], 10)
        self.assertFalse(decision['ordered_event_time'])
        self.assertFalse(decision['snapshot_parity_eligible'])
        self.assertFalse(ledger.admit(self.event(11, 'object:2'), 11)['snapshot_parity_eligible'])

    def test_snapshot_time_must_cover_admitted_events_and_not_rewind(self):
        ledger = DeliveryLedger()
        with self.assertRaises(ContractError):
            ledger.admit(self.event(11), 10)
        ledger.admit(self.event(), 10)
        with self.assertRaises(ContractError):
            ledger.admit(self.event(), 9)

    def test_invalid_identity_and_clock_are_refused(self):
        ledger = DeliveryLedger()
        for value in (True, 1.5, '10', -1):
            with self.subTest(value=value), self.assertRaises(ContractError):
                ledger.admit(self.event(value), 10)
        with self.assertRaises(ContractError):
            ledger.admit(self.event(identity=''), 10)
        with self.assertRaises(ContractError):
            DeliveryLedger(profile='unknown')

    def test_detection_manifest_does_not_claim_a_correlation_window(self):
        contract = execution_contract('a'*64, kind='detection')
        self.assertEqual(contract['window']['scope'], 'detection')
        self.assertEqual(contract['window']['sql']['bounds'], 'all_stored_delivered_occurrences')
        self.assertNotIn('duration_seconds', contract['window'])
        self.assertFalse(DeliveryLedger(kind='detection').admit(self.event(), 10)['snapshot_parity_eligible'])
        with self.assertRaises(ContractError):
            execution_contract('a'*64, kind='unknown')

    def test_contract_exposes_distinct_acknowledgements_and_window_clocks(self):
        value = execution_contract('a'*64)
        self.assertEqual(value['schema'], 'rsigma-comparison/1')
        self.assertEqual(value['rules_sha256'], 'a'*64)
        self.assertEqual(value['window']['sql']['bounds'], 'closed_closed')
        self.assertEqual(value['window']['daemon']['clock'], 'incoming_matching_event_timestamp')
        self.assertFalse(value['acknowledgements']['http_accepted']['detector_state_durable'])
        self.assertFalse(value['acknowledgements']['event_processed']['effect_published'])
        with self.assertRaises(ContractError):
            execution_contract('not-a-digest')


if __name__ == '__main__':
    unittest.main()
