"""Exercise input attribution through the report writer with small local executables."""
import json
import subprocess
import tempfile
import unittest
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import corpus
import qualify


class InputReceiptTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.sources = {}
        for role in ('rsigma', 'rsigma-data'):
            directory = self.root / role
            directory.mkdir()
            tool = directory / 'tool'
            tool.write_text(f'#!/bin/sh\necho {role}\n')
            tool.chmod(0o700)
            self.sources[role] = tool
        for name in ('manifest.json', 'contract.json', 'events.jsonl', 'oracle.jsonl', 'sigmahq-archive'):
            self.sources[name] = self.root / name
        rules = [{'id': 'one', 'selection': 'reference'}, {'id': 'old', 'selection': 'upstream_unsupported'}]
        self.sources['manifest.json'].write_text(json.dumps({'rules': rules}))
        self.sources['contract.json'].write_text('fixture contract')
        self.sources['sigmahq-archive'].write_text('fixture archive')
        events = ['{"v":1}', '{"v":2}']
        self.sources['events.jsonl'].write_text('\n'.join(events) + '\n')
        self.sources['oracle.jsonl'].write_text('\n'.join(json.dumps({
            'occurrence': str(i), 'input_sha256': corpus.digest(wire.encode()),
            'logical_sha256': corpus.logical_digest(json.loads(wire)), 'expected': [] if i else ['one'],
        }) for i, wire in enumerate(events)) + '\n')
        self.initial = {role: corpus.file_digest(path) for role, path in self.sources.items()}
        self.replace_at = None
        self.args = SimpleNamespace(rsigma=self.sources['rsigma'], data=self.sources['rsigma-data'],
                                    archive=self.sources['sigmahq-archive'], output=self.root / 'out')
        stack.enter_context(patch.object(qualify, 'HERE', self.root))
        stack.enter_context(patch.object(qualify, 'CONTRACT', self.sources['contract.json']))
        self.read_json = corpus.read_json
        stack.enter_context(patch.object(corpus, 'read_json', self.read_fixture))
        stack.enter_context(patch.object(corpus, 'stage', self.stage))
        stack.enter_context(patch.object(qualify, 'call', self.call_product))
        stack.enter_context(patch.object(qualify, 'validate'))
        stack.enter_context(patch.object(qualify, 'check_native', return_value=Counter(one=1)))
        stack.enter_context(patch.object(qualify, 'check_sql', self.sql))
        schema = [{'version': 'local'}, *({'name': key, 'type': 'String'}
                                        for key in ('occurrence', 'original', 'payload'))]
        stack.enter_context(patch.object(qualify, 'clickhouse', return_value=schema))

    def replace_originals(self):
        for role, path in self.sources.items():
            replacement = self.root / 'replacement'
            replacement.write_text(f'replaced {role}\n')
            replacement.replace(path)

    def read_fixture(self, path):
        if self.replace_at == 'first-fixture-read' and path.name == 'manifest.json':
            self.replace_originals()
        return self.read_json(path)

    def stage(self, archive, inventory, scratch):
        self.assertEqual(archive.read_text(), 'fixture archive')
        self.assertEqual(inventory['rules'][0]['id'], 'one')
        return {'selected': scratch / 'selected.yml'}

    def call_product(self, argv, expected=0):
        role = subprocess.check_output([argv[0]], text=True).strip()
        if argv[1] == 'native':
            self.assertEqual(role, 'rsigma-data')
            self.assertEqual(argv[2].read_text(), 'fixture contract')
            return '\n'.join(json.dumps({'payload': wire}) for wire in argv[3].read_text().splitlines())
        if argv[1] == 'qualify':
            self.assertEqual(role, 'rsigma-data')
            self.assertEqual(argv[2].read_text(), 'fixture contract')
            issues = [{'code': 'payload_column_type_mismatch', 'field': None}] if expected else []
            return json.dumps({'issues': issues, 'rules': [{'rule': 'one', 'compatible': True,
                               'issues': []}], 'contract_id': 'fixture'})
        self.assertEqual(role, 'rsigma')
        self.assertIn('convert', argv)
        return json.dumps({'queries': [{'rule_id': 'one', 'query': 'SELECT 1'}]})

    def sql(self, queries, rows, scratch, output, expected):
        self.assertEqual(len(rows), 2)
        self.assertEqual(len(expected), 1)
        if self.replace_at == 'sql':
            self.replace_originals()
        return Counter(one=1)

    def report(self):
        qualify.run(self.args)
        return corpus.read_json(self.args.output / 'report.json')

    def test_same_basename_retains_both_executable_roles(self):
        report = self.report()
        self.assertEqual(report['inputs_sha256'].get('rsigma'), self.initial['rsigma'])
        self.assertEqual(report['inputs_sha256'].get('rsigma-data'), self.initial['rsigma-data'])

    def test_post_use_atomic_replacements_preserve_all_input_digests(self):
        self.replace_at = 'sql'
        report = self.report()
        self.assertEqual(report['inputs_sha256']['contract.json'], self.initial['contract.json'])
        self.assertEqual(report['inputs_sha256'], self.initial)
        self.assertEqual(report['input_paths'], {role: str(path) for role, path in self.sources.items()})

    def test_replacement_at_first_read_preserves_consumed_fixtures_and_executables(self):
        self.replace_at = 'first-fixture-read'
        self.assertEqual(self.report()['inputs_sha256'], self.initial)
