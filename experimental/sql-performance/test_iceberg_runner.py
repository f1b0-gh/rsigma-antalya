import unittest
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
from unittest.mock import patch
import run_iceberg_runner
from iceberg_runner import admit, prepared_query, identity_refusal, RunnerClient
from harness import SemanticMismatch


class IcebergRunnerTests(unittest.TestCase):
    def test_missing_duplicate_and_foreign_occurrences_are_refused(self):
        for rows in ([], [{'id': '0'}, {'id': '0'}], [{'id': '64'}]):
            with self.assertRaises(SemanticMismatch):
                admit(rows, 'detection', [0])

    def test_correlation_count_requires_matching_complete_contributions(self):
        for rows in ([{'event_count': 2, '__rsigma_contributions': []}],
                     [{'event_count': 2, '__rsigma_contributions': [
                         {'event_id': '0', 'timestamp': 1700000000000000},
                         {'event_id': '0', 'timestamp': 1700000000000000}]}]):
            with self.assertRaises(SemanticMismatch):
                admit(rows, 'correlation', [0, 64])

    def test_refusal_diagnostic_does_not_accept_an_echoed_sql_literal(self):
        self.assertFalse(identity_refusal("DB::Exception: Unknown function (in query: throwIf(x, 'RSigma: conflicting or empty event identity'))"))
        self.assertTrue(identity_refusal('Antalya HTTP 500: Code: 395. DB::Exception: RSigma: conflicting or empty event identity: While executing throwIf'))

    def test_incomplete_query_logs_cannot_qualify_a_campaign(self):
        from iceberg_runner import require_counters
        for counters in ({'status': 'unavailable'}, {'status': 'available', 'rows': []},
                         {'status': 'available', 'rows': [['another-query']]},
                         {'status': 'available', 'rows': [['timed-query']]},
                         {'status': 'available', 'rows': [['timed-query', 1, 0, 0, 0, {}]]}):
            with self.assertRaises(ValueError):
                require_counters(counters, ['timed-query'])
        require_counters({'status': 'available', 'rows': [['timed-query', 1, 0, 0, 0,
                          {'ParquetPrunedRowGroups': 4}]]}, ['timed-query'])

    def test_runner_parser_allowance_stays_bounded(self):
        from types import SimpleNamespace
        calls = []
        def post(*args, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(ok=True, text='ok')
        client = RunnerClient(SimpleNamespace(session=SimpleNamespace(post=post), ch='fixture'))
        client.raw('SELECT 1', {'max_query_size': str(1024**2+19)})
        self.assertEqual(calls[0]['params']['max_query_size'], str(1024**2+19))
        with self.assertRaises(ValueError):
            client.raw('SELECT 1', {'max_query_size': str(1024**2+20)})
        self.assertEqual(len(calls), 1)

    def test_export_retains_snapshot_and_typed_http_parameters(self):
        exported={'sql':'SELECT {rsigma_as_of:Int64}', 'settings':{'iceberg_snapshot_id':'123'},
                  'parameters':{'rsigma_as_of':-1, 'rsigma_tenant':'a'}}
        query=prepared_query(exported,123)
        self.assertEqual(query.sql,exported['sql'])
        self.assertEqual(query.settings['iceberg_snapshot_id'],'123')
        self.assertEqual(query.settings['param_rsigma_as_of'],'-1')
        with self.assertRaises(ValueError): prepared_query(exported,124)


class IcebergRunnerFailureTests(unittest.TestCase):
    def test_service_failure_keeps_an_incomplete_report_and_cause(self):
        class MissingService:
            def __init__(self, output):
                pass
            def __enter__(self):
                raise OSError('deliberately unavailable fixture')
            def __exit__(self, *error):
                return False
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / 'exporter'
            binary.write_bytes(b'fixture')
            args = SimpleNamespace(output=root/'run', baseline=binary, current=binary, rows=65536, sessions=1)
            with patch.object(run_iceberg_runner, 'IcebergServices', MissingService):
                with self.assertRaises(OSError):
                    run_iceberg_runner.run(args)
            report = json.loads((args.output/'report.json').read_text())
            self.assertFalse(report['complete'])
            self.assertEqual(report['failure']['causes'][0]['type'], 'OSError')
            self.assertTrue((args.output/'sources'/'iceberg_runner.py').is_file())
