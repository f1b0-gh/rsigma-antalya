"""Live controls for count-preserving corruption of corpus occurrence identities."""
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

from corpus import generate
import qualify_corpus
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
        report = qualify(self.dataset, self.root / 'unchanged', IMAGE, insert_batch_rows=303)
        self.assertEqual(report['status'], 'passed')
        self.assertEqual([part['rows'] for part in report['insertion_batches']], [303, 303])

    def refuse_mutation(self, name, replace, **options):
        run = qualify_corpus.execute_owned
        injected = []

        def execute(fixture, destination, sql, *args, **kwargs):
            mutated = replace(sql)
            self.assertNotEqual(sql, mutated)
            injected.append(True)
            return run(fixture, destination, mutated, *args, **kwargs)

        output = self.root / name
        with patch('qualify_corpus.execute_owned', side_effect=execute):
            with self.assertRaises(AssertionError):
                qualify(self.dataset, output, IMAGE, **options)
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

    def test_both_materialized_installations_emit_exact_occurrences(self):
        for mode, views in [('mv-bundle', 1), ('mv-individual', 263)]:
            with self.subTest(mode=mode):
                report = qualify(self.dataset, self.root / mode, IMAGE, mode=mode, insert_batch_rows=303)
                self.assertEqual(report['status'], 'passed')
                self.assertEqual([part['rows'] for part in report['insertion_batches']], [303, 303])
                self.assertEqual(report['materialized_view_checks']['installed_views'], views)
                self.assertEqual(report['materialized_view_checks']['alerts'], report['matches_by_route']['hot'])

    def test_wrong_stored_rule_version_is_refused(self):
        self.refuse_mutation('wrong-version', lambda sql: re.sub(
            r"'[a-f0-9]{64}' AS rule_version", "'wrong-version' AS rule_version", sql), mode='mv-bundle')

    def test_materialized_bundle_handles_multiple_insert_blocks(self):
        dataset = self.root / 'multiple-blocks-input'
        generate(dataset, 303000)
        report = qualify(dataset, self.root / 'multiple-blocks-output', IMAGE, mode='mv-bundle',
                         insert_batch_rows=0)
        self.assertEqual(report['observed_input_rows'], 303000)

    def test_swapped_stored_attribution_with_identical_counts_is_refused(self):
        # Only the first occurrence is changed: the installed MV, not reference queries.
        self.refuse_mutation('swapped-stored', lambda sql: sql.replace(
            '`event.id` AS event_id',
            "multiIf(`event.id`='corpus-0000000000','corpus-0000000001',"
            "`event.id`='corpus-0000000001','corpus-0000000000',`event.id`) AS event_id", 1), mode='mv-bundle')


if __name__ == '__main__':
    unittest.main()
