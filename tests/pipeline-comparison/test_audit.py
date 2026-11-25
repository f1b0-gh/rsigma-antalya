"""Controller receipts prove identity coverage, including periodic-query gaps."""
import json
from pathlib import Path
import tempfile
import unittest

from audit import CaseAudit
from completeness import CompletenessCode, CompletenessError
from failures import FailureContext, Operation, SchemaFailure, TransportFailure, UnexpectedFailure


class AuditTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source = self.root / 'derived.xml'
        self.source.write_bytes(b'<Events><Event/><Event/></Events>')
        self.rows = [{'event_id': 'normalized:0', 'timestamp': 100},
                     {'event_id': 'normalized:1', 'timestamp': 101}]

    def audit(self):
        audit = CaseAudit(self.root, expected_count=2)
        audit.source(self.source)
        audit.normalized(self.rows)
        return audit

    def delivered(self, audit):
        for ordinal in range(2):
            for stage in ('daemon_evaluation', 'sql_ingestion'):
                audit.begin(stage, ordinal, 'delivery-1')
                audit.verified(stage, ordinal, 'delivery-1', 'fixture://proof', 'fixture_observation')

    def test_unwindowed_detection_accounts_for_every_delivered_item(self):
        audit = self.audit()
        self.delivered(audit)
        audit.sql_completed(0, 101, 'detection', self.rows)
        result = audit.report()
        self.assertTrue(result['all_accounted'])
        self.assertTrue(result['all_successful'])
        self.assertEqual(json.loads((self.root / 'replay.json').read_text())['items'], [])

    def test_periodic_query_does_not_cover_events_outside_every_window(self):
        audit = self.audit()
        self.delivered(audit)
        audit.sql_completed(0, 110, 'count', self.rows)
        result = audit.report()
        self.assertFalse(result['all_accounted'])
        problems = result['problems']
        self.assertEqual([item['stage'] for item in problems], ['sql_evaluation', 'sql_evaluation'])
        self.assertEqual({item['source']['ordinal'] for item in problems}, {0, 1})

    def test_window_is_closed_and_does_not_count_expired_item(self):
        audit = self.audit()
        self.delivered(audit)
        audit.sql_completed(0, 106, 'count', self.rows)
        result = audit.report()
        self.assertEqual([item['source']['ordinal'] for item in result['problems']], [0])

    def test_begin_persists_uncertainty_before_side_effect(self):
        audit = self.audit()
        audit.begin('sql_ingestion', 0, 'insert-1')
        report = json.loads((self.root / 'coverage.json').read_text())
        receipt = next(row for row in report['receipts'] if row['stage'] == 'sql_ingestion')
        self.assertEqual(receipt['outcome'], 'unconfirmed')
        audit.verified('sql_ingestion', 0, 'insert-1', 'fixture://insert', 'http_completed')
        report = audit.report()
        outcomes = [row['outcome'] for row in report['transitions'] if row['stage'] == 'sql_ingestion']
        self.assertEqual(outcomes, ['unconfirmed', 'verified'])
        self.assertEqual(len([row for row in report['receipts'] if row['stage'] == 'sql_ingestion']), 1)

    def test_terminal_transition_cannot_be_rewritten(self):
        audit = self.audit()
        audit.begin('sql_ingestion', 0, 'insert-1')
        audit.verified('sql_ingestion', 0, 'insert-1', 'fixture://insert', 'http_completed')
        with self.assertRaises(CompletenessError):
            audit.verified('sql_ingestion', 0, 'insert-1', 'fixture://different', 'http_completed')

    def test_late_failure_conflicts_with_verified_attempt_and_preserves_cause(self):
        audit = self.audit()
        self.delivered(audit)
        audit.sql_completed(0, 101, 'detection', self.rows)
        self.assertTrue(audit.to_dict()['all_successful'])
        original = RuntimeError('late contradictory failure')
        with self.assertRaises(CompletenessError) as caught:
            audit.failed('daemon_evaluation', 0, 'delivery-1', original)
        self.assertEqual(caught.exception.code, CompletenessCode.CONFLICTING_RECEIPT)
        self.assertIs(caught.exception.__cause__, original)

    def test_batch_failure_without_known_record_refusal_cannot_hide_verified_conflict(self):
        audit = self.audit()
        original = SchemaFailure(FailureContext('normalization'))
        with self.assertRaises(CompletenessError) as caught:
            audit.failed('normalization', None, 'n0', original)
        self.assertIs(caught.exception.__cause__, original)

    def test_source_manifest_exists_before_normalization_failure(self):
        audit = CaseAudit(self.root, expected_count=2)
        audit.source(self.source)
        audit.begin('normalization', 'all', 'normalize-1')
        failure = SchemaFailure(FailureContext('normalization'))
        audit.failed('normalization', 'all', 'normalize-1', failure)
        result = audit.report()
        failures = [row for row in result['receipts'] if row['stage'] == 'normalization']
        self.assertEqual(len(failures), 2)
        self.assertEqual({row['event_id'] for row in failures},
                         {row['event_id'] for row in result['expected_occurrences']})
        self.assertTrue(all(row['failure']['code'] == 'schema' for row in failures))

    def test_explicit_selection_records_undelivered_occurrence_out_of_scope(self):
        audit = CaseAudit(self.root, expected_count=2, selected_ordinals=[0])
        audit.source(self.source)
        audit.normalized(self.rows)
        result = audit.report()
        self.assertEqual(len(result['expected_occurrences']), 1)
        self.assertEqual(result['selection'], {'selected_ordinals': [0], 'excluded_ordinals': [1],
                                              'source_occurrence_count': 2})

    def test_normalized_identity_conflict_is_refused_before_proof(self):
        audit = CaseAudit(self.root, expected_count=2)
        audit.source(self.source)
        with self.assertRaises(CompletenessError):
            audit.normalized([self.rows[0], self.rows[0]])

    def test_record_outcomes_bind_the_rejected_or_unsupported_source_ordinal(self):
        for status, outcome, code in (('rejected', 'rejected', 'schema'),
                                       ('unsupported', 'unsupported', 'unsupported')):
            with self.subTest(status=status):
                audit = CaseAudit(self.root, expected_count=2)
                audit.source(self.source)
                audit.begin('normalization', None, 'n0')
                records = [{'ordinal': 0, 'occurrence': 'normalized:0', 'status': 'accepted'},
                           {'ordinal': 1, 'occurrence': 'normalized:1', 'status': status}]
                audit.normalized([self.rows[0]], records=records)
                # A later fixture-wide refusal must not replace known per-item outcomes.
                audit.failed('normalization', None, 'n0', SchemaFailure(FailureContext('normalization')))
                receipts = [row for row in audit.to_dict()['receipts'] if row['stage'] == 'normalization']
                self.assertEqual([row['outcome'] for row in receipts], ['verified', outcome])
                self.assertEqual(receipts[1]['failure']['code'], code)
                self.assertEqual(receipts[1]['event_id'], audit.raw_id(1))
                summary = audit.to_dict()['batch_failures']
                self.assertEqual(len(summary), 1)
                self.assertEqual(summary[0]['stage'], 'normalization')
                self.assertEqual(summary[0]['code'], 'schema')

    def test_duplicate_record_ordinal_cannot_mask_missing_source_occurrence(self):
        audit = CaseAudit(self.root, expected_count=2)
        audit.source(self.source)
        records = [{'ordinal': 0, 'occurrence': 'normalized:0', 'status': 'accepted'},
                   {'ordinal': 0, 'occurrence': 'normalized:1', 'status': 'accepted'}]
        with self.assertRaises(CompletenessError):
            audit.normalized(self.rows, records=records)

    def test_ambiguous_write_is_unconfirmed_and_unknown_failure_stops(self):
        for failure_type, action in ((TransportFailure, 'verify_existing_effect'),
                                      (UnexpectedFailure, 'stop')):
            with self.subTest(failure=failure_type):
                audit = self.audit()
                context = audit.begin('sql_ingestion', 0, 'insert-1', Operation.WRITE)
                audit.failed('sql_ingestion', 0, 'insert-1', failure_type(context))
                report = audit.report()
                receipt = next(row for row in report['receipts'] if row['stage'] == 'sql_ingestion')
                self.assertEqual(receipt['outcome'], 'unconfirmed')
                problem = next(row for row in report['problems'] if row['stage'] == 'sql_ingestion'
                               and row['source']['ordinal'] == 0)
                self.assertEqual(problem['recovery_action'], action)
                self.assertFalse(report['all_accounted'])


if __name__ == '__main__':
    unittest.main()
