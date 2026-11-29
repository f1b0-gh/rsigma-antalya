import json
from pathlib import Path
import tempfile
import unittest
from generate import attack_events, sudo_event, write


class GeneratorTests(unittest.TestCase):
    def test_historical_counts_and_independent_negative_classes(self):
        rows = [sudo_event(i) for i in range(101)]
        self.assertEqual(sum(expected for _, expected in rows), 21)
        self.assertEqual(sum(row['linux.file'] is None for row, _ in rows), 17)
        self.assertEqual(sum(row['event.outcome'] == '' for row, _ in rows), 1)
        self.assertTrue(all(not expected for _, expected in rows[21:]))
        self.assertEqual(len({row['event.id'] for row, _ in rows}), 101)

    def test_amplification_keeps_unique_occurrences_and_nulls(self):
        first, yes = sudo_event(0)
        repeated, repeated_yes = sudo_event(101)
        self.assertNotEqual(first['event.id'], repeated['event.id'])
        self.assertEqual(yes, repeated_yes)
        self.assertIsNone(sudo_event(122)[0]['linux.file'])

    def test_attack_multiplicity_and_legitimate_controls(self):
        rows = list(attack_events())
        self.assertEqual(len(rows), 6045)
        self.assertEqual(sum(len(rules) for _, rules in rows[:42]), 77)
        self.assertEqual(len({rule for _, rules in rows[:42] for rule in rules}), 24)
        self.assertEqual(sum(len(rules) for _, rules in rows[42:45]), 0)
        self.assertEqual(sum(len(rules) for _, rules in rows[45:]), 12)
        from collections import Counter
        self.assertEqual(Counter(event['source.ip'] for event, rules in rows if 0 in rules),
                         {'192.0.2.1': 2, '192.0.2.2': 2})

    def test_reproduction_and_existing_directory_refusal(self):
        with tempfile.TemporaryDirectory() as temporary:
            parent = Path(temporary)
            a = write(parent / 'a', 101)
            b = write(parent / 'b', 101)
            self.assertEqual(a, b)
            with self.assertRaises(FileExistsError):
                write(parent / 'a', 101)

class AuditTests(unittest.TestCase):
    def test_missing_duplicate_and_substituted_identities_fail(self):
        from run import audit
        expected = [{'event_id': 'one', 'rule_id': 'rule'}]
        good = {'event': {'event.id': 'one'}, 'rule_id': 'rule'}
        self.assertEqual(audit([good], expected)['detections'], 1)
        for bad in [[], [good, good], [{'event': {'event.id': 'other'}, 'rule_id': 'rule'}]]:
            with self.assertRaises(AssertionError):
                audit(bad, expected)

    def test_corpus_witnesses_cover_every_rule(self):
        from corpus import ROOT, terms, templates, matches
        corpus = json.loads((ROOT / 'scripts/clickhouse-corpus/corpus.json').read_text())
        parsed = {identity: terms(expression) for identity, expression in corpus['rules'].items()}
        rows = templates(parsed)
        self.assertEqual(len(rows), 303)
        for row, predicate in zip(rows, parsed.values()):
            self.assertTrue(matches(row, predicate))
        self.assertFalse(any(matches(rows[-3], predicate) for predicate in parsed.values()))

class CleanupTests(unittest.TestCase):
    def test_engine_timeout_still_removes_owned_container(self):
        from run import execute_engine
        import subprocess
        from unittest.mock import patch
        timeout = subprocess.TimeoutExpired(['docker', 'run'], 120)
        removed = subprocess.CompletedProcess(['docker', 'rm'], 0, '', '')
        with patch('run.subprocess.run', side_effect=[timeout, removed]) as call:
            with self.assertRaises(subprocess.TimeoutExpired):
                execute_engine('fixture-image', 'SELECT 1')
        launch, cleanup = [item.args[0] for item in call.call_args_list]
        self.assertEqual(cleanup, ['docker', 'rm', '-f', '-v', launch[launch.index('--name') + 1]])

    def test_failed_cleanup_cannot_return_success(self):
        from run import execute_engine
        import subprocess
        from unittest.mock import patch
        executed = subprocess.CompletedProcess(['docker', 'run'], 0, '', '')
        failed = subprocess.CompletedProcess(['docker', 'rm'], 1, '', 'daemon unavailable')
        with patch('run.subprocess.run', side_effect=[executed, failed]):
            with self.assertRaises(subprocess.CalledProcessError):
                execute_engine('fixture-image', 'SELECT 1')

class ScaleTests(unittest.TestCase):
    def test_scale_oracle_handles_partial_template_cycles(self):
        from scale_models import expected
        for count in [101, 122, 123, 139, 202, 10000]:
            population = [sudo_event(i) for i in range(count)]
            self.assertEqual(expected(count), {
                'rows': count,
                'matches': sum(match for _, match in population),
                'null_files': sum(event['linux.file'] is None for event, _ in population),
                'empty_outcomes': sum(event['event.outcome'] == '' for event, _ in population)})

    def test_model_scale_requests_a_single_count_from_each_cli_conversion(self):
        from scale_models import sql_for
        from unittest.mock import patch
        pipeline = Path(__file__).resolve().parents[1] / 'performance/detection-count.yml'
        def convert(argv, **kwargs):
            self.assertEqual(Path(argv[argv.index('-p') + 1]), pipeline)
            table = argv[argv.index('-O') + 1].removeprefix('table=')
            return f'SELECT countIf(predicate) AS matches FROM {table};'
        with tempfile.TemporaryDirectory() as directory:
            fixture = Path(directory)
            (fixture/'sudo.ndjson').write_text(json.dumps(sudo_event(0)[0]))
            with patch('scale_models.subprocess.check_output', side_effect=convert) as calls:
                sql = sql_for(Path('cli'), fixture, 101)
            self.assertEqual(calls.call_count, 3)
            for model in ('typed', 'json', 'hybrid'):
                self.assertIn(
                    f"SELECT '{model}' AS model, matches FROM "
                    f"(SELECT countIf(predicate) AS matches FROM security_{model})", sql)

    def test_scale_bounds_refuse_before_creating_output(self):
        from scale_models import run
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / 'forbidden'
            for rows, maximum in [(50000001, 50000001), (100, 50000000), (102, 101)]:
                with self.assertRaises(ValueError):
                    run(Path('/unused'), output, rows, maximum, 8 * 1024**3, 1200, 'unused')
            self.assertFalse(output.exists())

class ScaleCleanupTests(unittest.TestCase):
    def test_interrupted_client_stops_before_owned_container_removal(self):
        from scale_models import cleanup_profile
        from unittest.mock import Mock, patch
        import subprocess
        calls = []
        process = Mock()
        process.poll.return_value = None
        process.kill.side_effect = lambda: calls.append('kill')
        process.wait.side_effect = lambda **kwargs: calls.append('wait')
        def remove(command, **kwargs):
            calls.append(command)
            return subprocess.CompletedProcess(command, 0, '', '')
        with tempfile.TemporaryDirectory() as temporary:
            storage = Path(temporary) / 'owned'
            storage.mkdir()
            with patch('scale_models.subprocess.run', side_effect=remove):
                cleanup_profile(process, 'exact-owned-name', storage)
            self.assertFalse(storage.exists())
        self.assertEqual(calls, ['kill', 'wait', ['docker', 'rm', '-f', '-v', 'exact-owned-name']])

    def test_removal_failure_retains_storage_for_reconciliation(self):
        from scale_models import cleanup_profile
        from unittest.mock import patch
        import subprocess
        with tempfile.TemporaryDirectory() as temporary:
            storage = Path(temporary) / 'owned'
            storage.mkdir()
            failure = subprocess.CompletedProcess(['docker', 'rm'], 1, '', 'daemon unavailable')
            with patch('scale_models.subprocess.run', return_value=failure):
                with self.assertRaises(ExceptionGroup):
                    cleanup_profile(None, 'exact-owned-name', storage)
            self.assertTrue(storage.exists())
