"""Identity coverage and source-bound replay must fail closed."""
import hashlib
import unittest

import completeness as c
from failures import (FailureContext, Operation, SchemaFailure, UnsupportedFailure,
                      IoFailure, UnexpectedFailure, TransportFailure, CorruptionFailure,
                      IdentityFailure, AuthenticationFailure, TimeoutFailure, SubprocessFailure,
                      ProtocolFailure, CancelledFailure, RecoveryAction)


SOURCE = b'first occurrence\nsecond occurrence\n'
VERSION = 'pipeline-execution/1'


def expected():
    digest = hashlib.sha256(SOURCE).hexdigest()
    return [c.ExpectedOccurrence('one', c.SourceRef('fixture://source', digest, 0)),
            c.ExpectedOccurrence('two', c.SourceRef('fixture://source', digest, 1))]


def verified(event, attempt='attempt-1'):
    return c.StageReceipt(event, 'evaluation', attempt, c.Outcome.VERIFIED, VERSION,
                          proof_ref='fixture://proof', evidence_kind='isolated_process_counter')


class CompletenessTests(unittest.TestCase):
    def test_replay_cannot_downgrade_failure_recovery_policy(self):
        for failure_type in (CorruptionFailure, IdentityFailure, AuthenticationFailure,
                             IoFailure, UnexpectedFailure, SchemaFailure, UnsupportedFailure,
                             TransportFailure, TimeoutFailure, SubprocessFailure,
                             ProtocolFailure, CancelledFailure):
            for operation in (Operation.READ, Operation.WRITE):
                failure = failure_type(FailureContext('evaluation', occurrence_id='one',
                    attempt_id='attempt-1', operation=operation)).to_record()
                receipt = c.StageReceipt('one', 'evaluation', 'attempt-1', c.Outcome.FAILED,
                                         VERSION, failure)
                result = c.reconcile(expected(), ['evaluation'], [receipt, verified('two')], VERSION)
                original = result.replay_manifest.to_dict()
                c.verify_replay(original, expected(), VERSION, lambda _: SOURCE,
                                required_stages=['evaluation'])
                for action in RecoveryAction:
                    if action == failure.recovery_action:
                        continue
                    manifest = result.replay_manifest.to_dict()
                    manifest['items'][0]['recovery_action'] = action.value
                    with self.subTest(code=failure.code, operation=operation, action=action):
                        with self.assertRaises(c.CompletenessError):
                            c.verify_replay(manifest, expected(), VERSION, lambda _: SOURCE,
                                            required_stages=['evaluation'])

    def test_known_failure_rejection_and_unsupported_are_accounted_not_successful(self):
        for failure_type, outcome, action in (
                (TransportFailure, c.Outcome.FAILED, 'retry'),
                (SchemaFailure, c.Outcome.REJECTED, 'correct_input'),
                (UnsupportedFailure, c.Outcome.UNSUPPORTED, 'upgrade')):
            with self.subTest(outcome=outcome):
                failure = failure_type(FailureContext('evaluation', occurrence_id='one',
                                                       attempt_id='attempt-1')).to_record()
                receipt = c.StageReceipt('one', 'evaluation', 'attempt-1', outcome, VERSION, failure)
                result = c.reconcile(expected(), ['evaluation'], [receipt, verified('two')], VERSION)
                self.assertTrue(result.all_accounted)
                self.assertFalse(result.all_successful)
                self.assertEqual(result.problems[0].recovery_action.value, action)
                selected = c.verify_replay(result.replay_manifest.to_dict(), expected(), VERSION,
                    lambda uri: SOURCE, required_stages=['evaluation'])
                self.assertEqual(selected[0].recovery_action.value, action)

    def test_unknown_failure_and_write_ambiguity_are_not_terminal_accounting(self):
        for failure_type, operation, action in ((UnexpectedFailure, Operation.READ, 'stop'),
                (TransportFailure, Operation.WRITE, 'verify_existing_effect')):
            with self.subTest(failure=failure_type):
                failure = failure_type(FailureContext('evaluation', occurrence_id='one',
                    attempt_id='attempt-1', operation=operation)).to_record()
                receipt = c.StageReceipt('one', 'evaluation', 'attempt-1', c.Outcome.FAILED, VERSION, failure)
                result = c.reconcile(expected(), ['evaluation'], [receipt, verified('two')], VERSION)
                self.assertFalse(result.all_accounted)
                self.assertFalse(result.all_successful)
                self.assertEqual(result.problems[0].recovery_action.value, action)
                manifest = result.replay_manifest.to_dict()
                manifest['items'][0]['recovery_action'] = 'retry'
                with self.assertRaises(c.CompletenessError):
                    c.verify_replay(manifest, expected(), VERSION, lambda uri: SOURCE,
                                    required_stages=['evaluation'])

    def test_failure_cannot_be_reassigned_to_another_occurrence(self):
        failure = SchemaFailure(FailureContext('evaluation', occurrence_id='two',
                                               attempt_id='attempt-1')).to_record()
        receipt = c.StageReceipt('one', 'evaluation', 'attempt-1', c.Outcome.REJECTED, VERSION, failure)
        with self.assertRaises(c.CompletenessError):
            c.reconcile(expected(), ['evaluation'], [receipt], VERSION)

    def test_unknown_failure_code_is_refused(self):
        from dataclasses import replace
        failure = UnexpectedFailure(FailureContext('evaluation', occurrence_id='one',
                                                    attempt_id='attempt-1')).to_record()
        receipt = c.StageReceipt('one', 'evaluation', 'attempt-1', c.Outcome.FAILED, VERSION,
                                 replace(failure, code='not-a-known-code'))
        with self.assertRaises(c.CompletenessError):
            c.reconcile(expected(), ['evaluation'], [receipt], VERSION)

    def test_empty_manifest_and_duplicate_expected_ids_cannot_pass(self):
        for occurrences in ([], [expected()[0], expected()[0]]):
            with self.subTest(expected=occurrences), self.assertRaises(c.CompletenessError):
                c.reconcile(occurrences, ['evaluation'], [], VERSION)

    def test_duplicates_cannot_mask_a_missing_identity(self):
        result = c.reconcile(expected(), ['evaluation'], [verified('one'), verified('one')], VERSION)
        self.assertFalse(result.all_accounted)
        self.assertFalse(result.all_successful)
        self.assertEqual([item.event_id for item in result.problems], ['two'])
        self.assertEqual(len(result.receipts), 2)
        self.assertEqual(result.duplicate_receipts, 1)

    def test_no_alert_is_not_missing_evaluation_when_receipts_cover_every_item(self):
        result = c.reconcile(expected(), ['evaluation'], [verified('one'), verified('two')], VERSION)
        self.assertTrue(result.all_accounted)
        self.assertTrue(result.all_successful)
        self.assertEqual(result.problems, ())

    def test_conflicting_receipt_for_same_attempt_is_refused(self):
        other = c.StageReceipt('one', 'evaluation', 'attempt-1', c.Outcome.UNCONFIRMED, VERSION)
        with self.assertRaises(c.CompletenessError):
            c.reconcile(expected(), ['evaluation'], [verified('one'), other], VERSION)

    def test_attempt_selection_is_explicit_and_history_is_retained(self):
        rows = [verified('one'), verified('one', 'attempt-2'), verified('two')]
        uncertain = c.reconcile(expected(), ['evaluation'], rows, VERSION)
        self.assertFalse(uncertain.all_successful)
        result = c.reconcile(expected(), ['evaluation'], rows, VERSION,
                             active_attempts={('one', 'evaluation'): 'attempt-2'})
        self.assertTrue(result.all_successful)
        self.assertEqual(len(result.receipts), 3)

    def test_selected_success_cannot_hide_an_unconfirmed_effect(self):
        uncertain = c.StageReceipt('one', 'evaluation', 'attempt-2', c.Outcome.UNCONFIRMED, VERSION)
        result = c.reconcile(expected(), ['evaluation'],
            [verified('one'), uncertain, verified('two')], VERSION,
            active_attempts={('one', 'evaluation'): 'attempt-1'})
        self.assertFalse(result.all_accounted)
        self.assertEqual(result.problems[0].recovery_action.value, 'verify_existing_effect')

    def test_unknown_identity_or_stage_or_version_is_refused(self):
        for receipt in (verified('unknown'),
                        c.StageReceipt('one', 'unknown', 'attempt-1', c.Outcome.UNCONFIRMED, VERSION),
                        c.StageReceipt('one', 'evaluation', 'attempt-1', c.Outcome.UNCONFIRMED, 'other/1')):
            with self.subTest(receipt=receipt), self.assertRaises(c.CompletenessError):
                c.reconcile(expected(), ['evaluation'], [receipt], VERSION)

    def test_replay_verifies_immutable_source_before_selection(self):
        result = c.reconcile(expected(), ['evaluation'], [verified('one')], VERSION)
        selected = c.verify_replay(result.replay_manifest.to_dict(), expected(), VERSION,
                                   lambda uri: SOURCE, required_stages=['evaluation'])
        self.assertEqual([item.event_id for item in selected], ['two'])
        self.assertEqual(selected[0].source.ordinal, 1)
        self.assertEqual(selected[0].recovery_action.value, 'verify_existing_effect')
        with self.assertRaises(c.CompletenessError):
            c.verify_replay(result.replay_manifest.to_dict(), expected(), VERSION,
                            lambda uri: b'changed', required_stages=['evaluation'])

    def test_replay_cannot_change_ordinal_contract_or_recovery_action(self):
        result = c.reconcile(expected(), ['evaluation'], [], VERSION)
        for mutate in (lambda manifest: manifest['items'][0]['source'].update(ordinal=1),
                       lambda manifest: manifest.update(contract_version='other/1'),
                       lambda manifest: manifest['items'][0].update(recovery_action='retry')):
            manifest = result.replay_manifest.to_dict()
            mutate(manifest)
            with self.subTest(manifest=manifest), self.assertRaises(c.CompletenessError):
                c.verify_replay(manifest, expected(), VERSION, lambda uri: SOURCE,
                                required_stages=['evaluation'])

    def test_source_read_error_preserves_cause(self):
        result = c.reconcile(expected(), ['evaluation'], [], VERSION)
        original = OSError('unavailable')
        def unavailable(uri):
            raise original
        with self.assertRaises(c.CompletenessError) as caught:
            c.verify_replay(result.replay_manifest.to_dict(), expected(), VERSION, unavailable,
                            required_stages=['evaluation'])
        self.assertIs(caught.exception.__cause__, original)


if __name__ == '__main__':
    unittest.main()
