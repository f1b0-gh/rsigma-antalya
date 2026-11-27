"""Periodic recovery must execute and verify missing SQL work, not relabel gaps."""
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from audit import CaseAudit
from contract import canonical_json
from failures import FailureContext, PipelineFailure, TimeoutFailure
import run
from scenarios import SCENARIOS


class PeriodicRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source = self.root / 'source.json'
        self.source.write_text('[0,1,2,10]')
        self.rows = [{'event_id': f'normalized:{i}', 'timestamp': 100 + offset}
                     for i, offset in enumerate((0, 1, 2, 10))]
        self.delivered = list(self.rows)
        self.audit = CaseAudit(self.root)
        self.audit.source(self.source)
        self.audit.normalized(self.rows)
        for i in range(4):
            for stage in ('daemon_evaluation', 'sql_ingestion'):
                self.audit.begin(stage, i, 'd0')
                self.audit.verified(stage, i, 'd0', 'fixture://completed', 'test_receipt')
        self.audit.sql_completed(1, 101, 'correlation', self.rows[:2])
        self.audit.sql_completed(3, 110, 'correlation', self.rows)
        self.inventory = [dict(event_id=row['event_id'], timestamp=row['timestamp'] * 1_000_000,
                               data=canonical_json(row)) for row in self.rows]
        self.requests = []

    def read_inventory(self, *args, **kwargs):
        return b'\n'.join(json.dumps(row).encode() for row in self.inventory)

    def query(self, argv, prefix, *, stdin, **kwargs):
        request = json.loads(stdin)
        self.requests.append(request)
        raw = json.dumps(request).encode()
        Path(str(prefix) + '.stdout').write_bytes(raw)
        return raw

    def result(self, response, scenario, rows):
        if response['as_of_unix_micros'] == 102_000_000:
            return [{'group': 'WS-01.office.example', 'value': 2, 'events': ['e0', 'e2']}]
        return []

    def recover(self, scenario=None):
        with patch.object(run, 'sql', side_effect=self.read_inventory), \
                patch.object(run, 'command', side_effect=self.query), \
                patch.object(run, 'canonical_sql', side_effect=self.result):
            return run.recover_periodic(
                SimpleNamespace(query=Path('query'), output=self.root),
                'http://fixture/', 'test-token', 'pipeline_1234',
                scenario or SCENARIOS[1], 100, self.rows, self.delivered, self.audit)

    def test_executes_original_clocks_and_retains_initial_gap(self):
        self.assertFalse(self.audit.report()['all_successful'])
        result = self.recover()
        self.assertTrue(result['matched'])
        self.assertTrue(self.audit.report()['all_successful'])
        initial = json.loads((self.root / 'initial-coverage.json').read_text())
        self.assertEqual([x['source']['ordinal'] for x in initial['problems']], [2])
        self.assertEqual([q['as_of_unix_micros'] for q in self.requests],
                         [100_000_000, 101_000_000, 102_000_000, 110_000_000])
        self.assertEqual([row['timestamp'] for row in self.rows], [100, 101, 102, 110])

    def test_changed_source_refuses_before_query(self):
        self.source.write_text('changed')
        with self.assertRaises(PipelineFailure):
            self.recover()
        self.assertEqual(self.requests, [])
        self.assertFalse(self.audit.report()['all_successful'])

    def test_missing_physical_row_refuses_before_query(self):
        self.inventory.pop()
        with self.assertRaises(PipelineFailure):
            self.recover()
        self.assertEqual(self.requests, [])

    def test_extra_physical_row_refuses_before_query(self):
        self.inventory.append(self.inventory[0])
        with self.assertRaises(PipelineFailure):
            self.recover()
        self.assertEqual(self.requests, [])

    def test_declared_exact_retransmission_retains_physical_multiplicity(self):
        self.delivered.append(self.rows[0])
        self.inventory.append(self.inventory[0])
        self.assertTrue(self.recover()['matched'])
        actual = json.loads((self.root / 'recovery-inventory-before.json').read_text())
        self.assertEqual(len(actual), 5)
        self.assertTrue(self.audit.report()['all_successful'])

    def test_query_timeout_never_closes_missing_coverage(self):
        def timeout(*args, **kwargs):
            raise TimeoutFailure(FailureContext('sql_evaluation'))
        self.query = timeout
        with self.assertRaises(PipelineFailure):
            self.recover()
        self.assertFalse(self.audit.report()['all_successful'])

    def test_empty_alerts_cannot_replace_expected_correlation(self):
        self.result = lambda *args: []
        with self.assertRaises(PipelineFailure):
            self.recover()
        self.assertFalse(self.audit.report()['all_successful'])

    def test_changed_final_inventory_keeps_recovery_unconfirmed(self):
        initial = list(self.inventory)
        calls = []
        def changing(*args, **kwargs):
            calls.append(None)
            rows = initial if len(calls) == 1 else initial[:-1]
            return b'\n'.join(json.dumps(row).encode() for row in rows)
        self.read_inventory = changing
        with self.assertRaises(PipelineFailure):
            self.recover()
        self.assertFalse(self.audit.report()['all_successful'])

    def test_unconfirmed_ingestion_is_not_retried_as_sql_read(self):
        self.audit.begin('sql_ingestion', 0, 'uncertain-write')
        with self.assertRaises(PipelineFailure):
            self.recover()
        self.assertEqual(self.requests, [])


class LateWindowRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        source = self.root / 'source.json'
        source.write_text('[10,0,11,20]')
        self.rows = [{'event_id': f'normalized:{i}', 'timestamp': 100 + offset}
                     for i, offset in enumerate((10, 0, 11, 20))]
        self.delivered = self.rows[:3]
        self.audit = CaseAudit(self.root, selected_ordinals=[0, 1, 2])
        self.audit.source(source)
        self.audit.normalized(self.rows)
        for i, offset in enumerate((10, 10, 11)):
            for stage in ('daemon_evaluation', 'sql_ingestion'):
                self.audit.begin(stage, i, f'd{i}')
                self.audit.verified(stage, i, f'd{i}', 'fixture://completed', 'test_receipt')
            self.audit.sql_completed(i, 100 + offset, 'correlation', self.rows[:i + 1])
        self.inventory = [dict(event_id=row['event_id'], timestamp=row['timestamp'] * 1_000_000,
                               data=canonical_json(row)) for row in self.delivered]
        self.requests = []

    def query(self, argv, prefix, *, stdin, **kwargs):
        request = json.loads(stdin)
        self.requests.append(request)
        return stdin

    def result(self, response, scenario, rows):
        return [run.aggregate(['e0', 'e2'])] if response['as_of_unix_micros'] == 111_000_000 else []

    def recover(self):
        from window_cases import SCENARIO
        inventory = b'\n'.join(json.dumps(row).encode() for row in self.inventory)
        with patch.object(run, 'sql', return_value=inventory), \
                patch.object(run, 'command', side_effect=self.query), \
                patch.object(run, 'canonical_sql', side_effect=self.result):
            return run.recover_late_window(
                SimpleNamespace(query=Path('query'), output=self.root),
                'http://fixture/', 'test-token', 'pipeline_1234',
                SCENARIO, 100, self.rows, self.delivered, self.audit)

    def test_original_late_clock_is_evaluated_without_including_excluded_input(self):
        self.assertEqual([item['source']['ordinal'] for item in self.audit.report()['problems']], [1])
        self.assertTrue(self.recover()['matched'])
        coverage = self.audit.report()
        self.assertTrue(coverage['all_successful'])
        self.assertEqual(coverage['selection']['excluded_ordinals'], [3])
        self.assertEqual([q['as_of_unix_micros'] for q in self.requests],
                         [100_000_000, 110_000_000, 111_000_000])
        initial = json.loads((self.root / 'initial-coverage.json').read_text())
        self.assertEqual([item['source']['ordinal'] for item in initial['problems']], [1])

    def test_excluded_observation_in_storage_refuses_recovery(self):
        row = self.rows[3]
        self.inventory.append(dict(event_id=row['event_id'], timestamp=row['timestamp'] * 1_000_000,
                                   data=canonical_json(row)))
        with self.assertRaises(PipelineFailure):
            self.recover()
        self.assertEqual(self.requests, [])
        self.assertFalse(self.audit.report()['all_successful'])

    def test_wrong_recovered_correlation_remains_incomplete(self):
        self.result = lambda *args: []
        with self.assertRaises(PipelineFailure):
            self.recover()
        self.assertFalse(self.audit.report()['all_successful'])


if __name__ == '__main__':
    unittest.main()
