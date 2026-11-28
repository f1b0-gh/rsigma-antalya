import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import corpus
import qualify


class InventoryTests(unittest.TestCase):
    def setUp(self):
        self.inventory = corpus.read_json(corpus.HERE / 'manifest.json')

    def test_missing_rule(self):
        self.inventory['rules'].pop(0)
        with self.assertRaisesRegex(ValueError, 'inventory'):
            corpus.check_inventory(self.inventory)

    def test_duplicate_rule(self):
        self.inventory['rules'][1] = copy.deepcopy(self.inventory['rules'][0])
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            corpus.check_inventory(self.inventory)

    def test_drifted_rule(self):
        entry = self.inventory['rules'][0]
        with self.assertRaisesRegex(ValueError, 'digest'):
            corpus.check_rule(entry, b'title: drifted')

    def test_wrong_uuid_even_with_matching_digest(self):
        entry = self.inventory['rules'][0].copy()
        data = b'id: other\nlogsource: {category: webserver}\n'
        entry['sha256'] = hashlib.sha256(data).hexdigest()
        with self.assertRaisesRegex(ValueError, 'identity'):
            corpus.check_rule(entry, data)


class OutputTests(unittest.TestCase):
    def setUp(self):
        self.record = ('request-A', 'rule-A', 'original-hash', 'payload-hash')

    def test_duplicate_finding(self):
        with self.assertRaisesRegex(ValueError, 'extra'):
            corpus.compare([self.record], [self.record, self.record])

    def test_missing_occurrence(self):
        with self.assertRaisesRegex(ValueError, 'missing'):
            corpus.compare([self.record, ('request-B', *self.record[1:])], [self.record])

    def test_changed_payload(self):
        with self.assertRaisesRegex(ValueError, 'missing'):
            corpus.compare([self.record], [(*self.record[:3], 'other')])



class QualificationTests(unittest.TestCase):
    def test_wrong_reference_count_fails_even_when_combined_loads(self):
        paths = {name: Path(name + '.yml') for name in
                 ('reference', 'supplemental', 'selected', 'upstream_unsupported')}

        def cli(argv, expected=0):
            name = Path(argv[-1]).stem
            count = {'reference': 84, 'supplemental': 1, 'selected': 86,
                     'upstream_unsupported': 0}[name]
            refusal = name == 'upstream_unsupported'
            return json.dumps({
                'summary': {'total': count, 'compile_ok': count, 'detection_rules': count,
                            'parse_errors': int(refusal), 'compile_errors': 0, 'parse_warnings': 0},
                'parse_errors': ['selection | count() by clientip > 10'] if refusal else [],
            })

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(qualify, 'call', cli),
            self.assertRaisesRegex(ValueError, 'reference'),
        ):
            qualify.validate(Path('rsigma'), paths, Path(directory))


class OracleTests(unittest.TestCase):
    def test_erased_positive_refused(self):
        events = corpus.HERE / 'events.jsonl'
        oracle = (corpus.HERE / 'oracle.jsonl').read_text().splitlines()
        rule = corpus.read_json(corpus.HERE / 'manifest.json')['rules'][0]['id']
        rows = [json.loads(line) for line in oracle]
        for row in rows:
            if rule in row['expected']:
                row['expected'].remove(rule)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'bad.jsonl'
            path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
            with self.assertRaisesRegex(ValueError, 'positive'):
                corpus.requests(events, path, corpus.read_json(corpus.HERE / 'manifest.json')['rules'])

    def test_swapped_original_lines_refused(self):
        events = (corpus.HERE / 'events.jsonl').read_bytes().splitlines()
        events[0], events[1] = events[1], events[0]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'bad.jsonl'
            path.write_bytes(b'\n'.join(events) + b'\n')
            with self.assertRaisesRegex(ValueError, 'event/oracle identity'):
                corpus.requests(path, corpus.HERE / 'oracle.jsonl',
                                corpus.read_json(corpus.HERE / 'manifest.json')['rules'])
