"""Controller boundaries retain uncertainty and all cleanup failures."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import run
import runtime
import normalization
from failures import (AuthenticationFailure, CorruptionFailure, FailureContext,
                      Operation, PipelineFailure, ProtocolFailure, RecoveryAction,
                      SchemaFailure, TimeoutFailure, TransportFailure, UnsupportedFailure)
from scenarios import SCENARIOS


class CoverageTests(unittest.TestCase):
    def coverage(self, problems=(), *, successful=True, accounted=True, ready=True):
        return {'manifest_ready': ready, 'all_accounted': accounted,
                'all_successful': successful, 'problems': list(problems)}

    def test_success_requires_consistent_manifest_accounting_and_empty_problems(self):
        self.assertTrue(run.assess_coverage(self.coverage())['all_data_processed'])
        for overrides in ({'ready': False}, {'accounted': False},
                          {'problems': [{'event_id': 'one', 'stage': 'sql_evaluation',
                                        'failure_code': 'completeness.missing_receipt'}]}):
            with self.subTest(overrides=overrides), self.assertRaises(ProtocolFailure):
                run.assess_coverage(self.coverage(**overrides))

    def test_expected_gap_qualifies_schedule_without_claiming_all_processed(self):
        problem = {'event_id': 'one', 'stage': 'sql_evaluation',
                   'failure_code': 'completeness.missing_receipt'}
        result = run.assess_coverage(self.coverage([problem], successful=False, accounted=False), ['one'])
        self.assertTrue(result['matched'])
        self.assertFalse(result['all_data_processed'])
        self.assertFalse(run.assess_coverage(
            self.coverage([problem, problem], successful=False, accounted=False), ['one'])['matched'])

    def test_missing_success_field_cannot_qualify_an_expected_gap(self):
        malformed = self.coverage([{'event_id': 'one', 'stage': 'sql_evaluation',
                                    'failure_code': 'completeness.missing_receipt'}],
                                   successful=False, accounted=False)
        del malformed['all_successful']
        with self.assertRaises(ProtocolFailure):
            run.assess_coverage(malformed, ['one'])


class FinalizationTests(unittest.TestCase):
    def test_primary_and_both_cleanup_failures_survive_in_saved_report(self):
        primary = CorruptionFailure(FailureContext('normalization'), cause=ValueError('digest'))
        stopped = TimeoutFailure(FailureContext('daemon_shutdown', operation=Operation.WRITE),
                                 cause=TimeoutError())
        dropped = AuthenticationFailure(FailureContext('sql_cleanup', operation=Operation.WRITE))
        attempted = []

        def stop():
            attempted.append('stop')
            raise stopped

        def drop():
            attempted.append('drop')
            raise dropped

        class Audit:
            def report(self):
                return {'manifest_ready': True, 'all_accounted': False,
                        'all_successful': False, 'problems': []}

        with tempfile.TemporaryDirectory(prefix='pipeline-finalization-') as temporary:
            root = Path(temporary)
            case = {'name': 'fixture', 'matched': True}
            report = {'cases': [case], 'status': 'running', 'all_data_processed': True}
            with self.assertRaises(PipelineFailure) as raised:
                run.finalize_case(case, report, root, root, Audit(),
                                  [('daemon_shutdown', stop), ('sql_cleanup', drop)], primary)
            self.assertEqual(attempted, ['stop', 'drop'])
            codes = [cause.code for cause in raised.exception.to_record().causes]
            for code in ('corruption', 'timeout', 'authentication'):
                self.assertIn(code, codes)
            saved = json.loads((root / 'report.json').read_text())
            self.assertEqual(saved['status'], 'incomplete')
            self.assertFalse(saved['all_data_processed'])
            self.assertFalse(saved['cases'][0]['matched'])
            self.assertEqual(saved['cases'][0]['error']['code'], 'corruption')
            self.assertEqual(len(saved['cases'][0]['cleanup_errors']), 2)

    def test_cleanup_only_failure_revokes_a_previously_matched_case(self):
        class Audit:
            def report(self):
                return {'manifest_ready': True, 'all_accounted': True,
                        'all_successful': True, 'problems': []}

        def cleanup():
            raise ConnectionResetError()

        with tempfile.TemporaryDirectory(prefix='pipeline-cleanup-') as temporary:
            root = Path(temporary)
            case, report = {'matched': True}, {'status': 'running', 'all_data_processed': True}
            report['cases'] = [case]
            with self.assertRaises(TransportFailure):
                run.finalize_case(case, report, root, root, Audit(), [('sql_cleanup', cleanup)])
            self.assertFalse(case['matched'])
            self.assertEqual(report['status'], 'incomplete')
            self.assertEqual(case['error']['recovery_action'], 'verify_existing_effect')


class TypedBoundaryTests(unittest.TestCase):
    def test_malformed_engine_envelopes_are_protocol_failures_with_causes(self):
        for operation in (
                lambda: run.canonical_sql({}, SCENARIOS[0], []),
                lambda: run.canonical_daemon([{'rule_id': SCENARIOS[0].rule_id}], SCENARIOS[0], [])):
            with self.subTest(operation=operation):
                with self.assertRaises(ProtocolFailure) as raised:
                    operation()
                self.assertIsInstance(raised.exception.__cause__, KeyError)

    def test_wait_timeout_retains_transient_transport_causes(self):
        with tempfile.TemporaryDirectory(prefix='pipeline-wait-') as temporary:
            daemon = runtime.Daemon('unused', temporary, 'unused')
            class Running:
                def poll(self):
                    return None
            daemon.process = Running()
            transport = TransportFailure(FailureContext('status'), cause=ConnectionResetError())
            def unavailable():
                raise transport
            with patch.object(runtime.time, 'monotonic', side_effect=[0, 0, 31]), \
                    patch.object(runtime.time, 'sleep'), self.assertRaises(TimeoutFailure) as raised:
                daemon.wait(unavailable, 'processing', FailureContext('evaluation', operation=Operation.WRITE))
            self.assertIn('transport', [cause.code for cause in raised.exception.to_record().causes])
            self.assertEqual(raised.exception.to_record().recovery_action,
                             RecoveryAction.VERIFY_EXISTING_EFFECT)

    def test_wait_authentication_failure_is_not_swallowed_as_readiness_retry(self):
        with tempfile.TemporaryDirectory(prefix='pipeline-auth-') as temporary:
            daemon = runtime.Daemon('unused', temporary, 'unused')
            class Running:
                def poll(self):
                    return None
            daemon.process = Running()
            refused = AuthenticationFailure(FailureContext('readiness'), http_status=403)
            def unavailable():
                raise refused
            with self.assertRaises(AuthenticationFailure) as raised:
                daemon.wait(unavailable, 'readiness', FailureContext('daemon_start'))
            self.assertIs(raised.exception, refused)
            self.assertEqual(daemon.transient_failures, [])


class NormalizationBoundaryTests(unittest.TestCase):
    def test_rejected_input_requests_correction_and_unsupported_requests_upgrade(self):
        with tempfile.TemporaryDirectory(prefix='pipeline-receipt-kind-') as temporary:
            root = Path(temporary)
            source, output = root / 'source', root / 'output'
            source.write_bytes(b'source')
            output.write_bytes(b'output')
            receipt = {'contract': 'normalizr.event/2', 'mapping': 'windows-zeek/2',
                       'input_sha256': normalization.digest(source),
                       'output_sha256': normalization.digest(output),
                       'records': 4, 'accepted': 3, 'rejected': 1, 'unsupported': 0}
            with self.assertRaises(SchemaFailure) as rejected:
                normalization.verify_receipt(receipt, source, output)
            self.assertEqual(rejected.exception.to_record().recovery_action,
                             RecoveryAction.CORRECT_INPUT)
            receipt.update(rejected=0, unsupported=1)
            with self.assertRaises(UnsupportedFailure):
                normalization.verify_receipt(receipt, source, output)
            receipt.update(records=3)
            with self.assertRaises(ProtocolFailure):
                normalization.verify_receipt(receipt, source, output)

    def test_invalid_xml_before_command_execution_preserves_typed_cause(self):
        with tempfile.TemporaryDirectory(prefix='pipeline-source-') as temporary:
            root = Path(temporary)
            source = root / 'public-sysmon.xml'
            source.write_bytes(b'<Events><truncated')
            (root / 'provenance.json').write_text(json.dumps({'excerpt_sha256': normalization.digest(source)}))
            with patch.object(normalization, 'FIXTURES', root), \
                    self.assertRaises(SchemaFailure) as raised:
                normalization.normalize('not-invoked', SCENARIOS[0], root, 100)
            self.assertIsInstance(raised.exception.__cause__, normalization.ET.ParseError)


if __name__ == '__main__':
    unittest.main()
