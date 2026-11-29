"""Live controls for count-preserving corruption of corpus occurrence identities."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from corpus import generate
from qualify_corpus import IMAGE, qualify


@unittest.skipUnless(os.environ.get('RSIGMA_CORPUS_DOCKER_TESTS') == '1',
                     'set RSIGMA_CORPUS_DOCKER_TESTS=1 for the owned Docker controls')
class OccurrenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory(
            prefix='corpus-occurrences-', dir=os.environ['RSIGMA_TEST_ROOT'])
        cls.addClassCleanup(cls.temporary.cleanup)
        cls.root = Path(cls.temporary.name)
        cls.dataset = cls.root / 'dataset'
        cls.manifest = generate(cls.dataset, 606)
        if cls.manifest['oracle']['template_rule_ids'][0] == cls.manifest['oracle']['template_rule_ids'][1]:
            raise AssertionError('The swapped templates must have different rule assignments')

    def test_unchanged_occurrences_pass(self):
        report = qualify(self.dataset, self.root / 'unchanged', IMAGE)
        self.assertEqual(report['status'], 'passed')

    def refuse_mutation(self, name, replace):
        run = subprocess.run
        injected = []

        def execute(command, **kwargs):
            if command[:2] == ['docker', 'run']:
                original = kwargs['input'].decode()
                mutated = replace(original)
                self.assertNotEqual(original, mutated)
                kwargs['input'] = mutated.encode()
                injected.append(True)
            return run(command, **kwargs)

        output = self.root / name
        with patch('qualify_corpus.subprocess.run', side_effect=execute):
            with self.assertRaises(AssertionError):
                qualify(self.dataset, output, IMAGE)
        self.assertEqual(injected, [True])
        self.assertEqual(json.loads((output / 'report.json').read_text())['status'], 'failed')

    def test_duplicate_output_with_identical_rule_counts_is_refused(self):
        self.refuse_mutation('duplicate-output', lambda sql: sql.replace(
            '`event.id` AS event_id',
            "if(`event.id`='corpus-0000000303','corpus-0000000000',`event.id`) AS event_id"))

    def test_swapped_rule_attribution_with_identical_counts_is_refused(self):
        self.refuse_mutation('swapped-attribution', lambda sql: sql.replace(
            '`event.id` AS event_id',
            "multiIf(`event.id`='corpus-0000000000','corpus-0000000001',"
            "`event.id`='corpus-0000000001','corpus-0000000000',`event.id`) AS event_id"))

    def test_out_of_range_output_identity_is_refused(self):
        self.refuse_mutation('unknown-output', lambda sql: sql.replace(
            '`event.id` AS event_id',
            "if(`event.id`='corpus-0000000303','corpus-4294967296',`event.id`) AS event_id"))

    def test_null_output_tenant_is_refused(self):
        self.refuse_mutation('null-tenant', lambda sql: sql.replace(
            'SELECT tenant, event_id, ts, matched FROM (',
            'SELECT CAST(NULL AS Nullable(String)) AS tenant, event_id, ts, matched FROM ('))

    def test_missing_negative_input_with_identical_counts_is_refused(self):
        self.refuse_mutation('missing-negative', lambda sql: sql.replace(
            'SELECT `tenant`, `event.id`, `event.kind`',
            "SELECT `tenant`, if(`event.id`='corpus-0000000603',"
            "'corpus-0000000300',`event.id`), `event.kind`"))


if __name__ == '__main__':
    unittest.main()
