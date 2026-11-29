"""Independent boundary oracles must reject loss, duplicates, and false parity."""
import unittest
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

from runtime import CampaignError
from audit import CaseAudit
from failures import FailureContext, IoFailure, SchemaFailure
import window_cases


def hit(*events):
    return {'group': 'WS-01.office.example', 'value': 2, 'events': list(events)}


class WindowBoundaryTests(unittest.TestCase):
    def test_literal_window_coverage_gap_is_only_the_late_source_ordinal(self):
        for name, offsets, expected_gap in (
                ('exact-cutoff', [0, 5, 6, 20], []),
                ('late-outside-window', [10, 0, 11, 20], [1]),
                ('historical-restore', [0, 5, 11, 20], [])):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                source = root / 'derived.xml'
                source.write_bytes(b'<Events><Event/><Event/><Event/><Event/></Events>')
                audit = CaseAudit(root, selected_ordinals=[0, 1, 2])
                audit.source(source)
                rows = [{'event_id': f'e{ordinal}', 'timestamp': 100 + offset}
                        for ordinal, offset in enumerate(offsets)]
                audit.normalized(rows)
                evaluations = [10, 10, 11] if name == 'late-outside-window' else offsets[:3]
                for step, offset in enumerate(evaluations):
                    for stage in ('daemon_evaluation', 'sql_ingestion'):
                        audit.begin(stage, step, f'd{step}')
                        audit.verified(stage, step, f'd{step}', 'fixture://proof', 'fixture_observation')
                    audit.sql_completed(step, 100 + offset, 'correlation', rows[:step + 1])
                coverage = audit.to_dict()
                self.assertEqual([item['source']['ordinal'] for item in coverage['problems']], expected_gap)
                check = window_cases.assess_coverage(coverage, [audit.raw_id(value) for value in expected_gap])
                self.assertTrue(check['matched'])
                self.assertEqual(check['all_data_processed'], not expected_gap)
                self.assertEqual(coverage['selection']['excluded_ordinals'], [3])

    def test_cleanup_failure_preserves_primary_error_and_incomplete_report(self):
        original = SchemaFailure(FailureContext('normalization'))
        cleanup = IoFailure(FailureContext('daemon_cleanup'))
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            args = SimpleNamespace(output=root, normalizr=Path('unused'), rsigma=Path('unused'))
            report = {'cases': []}
            with patch.object(window_cases, 'normalize', side_effect=original), \
                    patch.object(window_cases.Daemon, 'stop', side_effect=cleanup), \
                    self.assertRaises(SchemaFailure) as caught:
                window_cases.run_window_case(args, 'unused', 'unused', 'exact-cutoff',
                                             window_cases.CASES['exact-cutoff'], report)
            self.assertIs(caught.exception, original)
            saved = json.loads((root / 'exact-cutoff' / 'comparison.json').read_text())
            self.assertEqual(saved['error']['code'], 'schema')
            self.assertEqual(saved['cleanup_errors'][0]['code'], 'io')
            self.assertFalse(saved['matched'])
            self.assertFalse(saved['all_data_processed'])
            self.assertEqual(saved['status'], 'incomplete')

    def test_exact_cutoff_retains_boundary_then_expires_older_event(self):
        result = window_cases.compare_case(
            'exact-cutoff', [hit('e0', 'e1'), hit('e1', 'e2')],
            [[], [hit('e0', 'e1')], [hit('e1', 'e2')]])
        self.assertTrue(result['matched'])

    def test_exclusive_cutoff_regression_fails(self):
        result = window_cases.compare_case('exact-cutoff', [hit('e1', 'e2')],
                                           [[], [], [hit('e1', 'e2')]])
        self.assertFalse(result['matched'])

    def test_late_event_requires_corrected_pair_and_retains_exploratory_profile(self):
        result = window_cases.compare_case('late-outside-window', [hit('e0', 'e1')],
                                           [[], [], [hit('e0', 'e2')]])
        self.assertFalse(result['matched'])
        parity = window_cases.compare_case('late-outside-window', [hit('e0', 'e2')],
                                           [[], [], [hit('e0', 'e2')]])
        self.assertTrue(parity['matched'])
        self.assertEqual(window_cases.CASES['late-outside-window']['delivery_profile'],'exploratory')

    def test_duplicate_alert_cannot_be_hidden(self):
        result = window_cases.compare_case('late-outside-window',
            [hit('e0', 'e1'), hit('e0', 'e1')], [[], [], [hit('e0', 'e2')]])
        self.assertFalse(result['matched'])

    def test_missing_sql_checkpoint_is_incomplete(self):
        with self.assertRaises(CampaignError):
            window_cases.compare_case('exact-cutoff', [], [])

    def test_historical_restore_requires_retained_entry_and_correct_evidence(self):
        for restored in (None, 0, 2, True):
            with self.subTest(restored=restored):
                result = window_cases.compare_case('historical-restore', [hit('e0', 'e1')],
                    [[], [hit('e0', 'e1')], []], restored_entries=restored)
                self.assertFalse(result['matched'])
        result = window_cases.compare_case('historical-restore', [hit('e0', 'e1')],
            [[], [hit('e0', 'e1')], []], restored_entries=1)
        self.assertTrue(result['matched'])


if __name__ == '__main__':
    unittest.main()
