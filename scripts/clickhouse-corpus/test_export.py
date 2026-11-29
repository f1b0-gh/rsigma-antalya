import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('corpus_export', HERE / 'export.py')
exporter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(exporter)


class ExportTests(unittest.TestCase):
    def test_export_is_complete_and_refuses_overwrite(self):
        parent = Path('/tmp/rsigma')
        parent.mkdir(mode=0o700, exist_ok=True)
        self.assertFalse(parent.is_symlink())
        self.assertEqual(parent.stat().st_uid, os.getuid())
        with tempfile.TemporaryDirectory(prefix='corpus-export-test-', dir=parent) as work:
            destination = Path(work) / 'export'
            manifest = exporter.export(destination)
            self.assertEqual(json.loads((destination / 'manifest.json').read_text()), manifest)
            self.assertEqual(set(manifest['files']), {p.name for p in destination.glob('*.sql')})
            for name, metadata in manifest['files'].items():
                content = (destination / name).read_bytes()
                self.assertEqual(metadata['bytes'], len(content))
                self.assertEqual(metadata['sha256'], hashlib.sha256(content).hexdigest())
            before = {p.name: p.read_bytes() for p in destination.iterdir()}
            with self.assertRaises(FileExistsError):
                exporter.export(destination)
            self.assertEqual(before, {p.name: p.read_bytes() for p in destination.iterdir()})

    def test_alert_version_changes_with_detection_semantics(self):
        original = exporter.load()
        changed = copy.deepcopy(original)
        changed['rules']['rule_0028'] = "`event.action.idx` = 'different'"
        self.assertNotEqual(exporter.version(original), exporter.version(changed))
        changed = copy.deepcopy(original)
        changed['provenance'] = 'Editorial clarification only'
        self.assertEqual(exporter.version(original), exporter.version(changed))

    def test_unproven_boolean_forms_are_rejected(self):
        corpus = exporter.load()
        for bad in [
            "`event.action.idx` = 'id_rsa' AND `event.action.idx` = 'never' OR `event.action.idx` = 'zzzz'",
            "not(position(`event.action.idx`, 'id_rsa') > 0)",
        ]:
            changed = copy.deepcopy(corpus)
            changed['rules']['rule_0028'] = bad
            with self.assertRaises(ValueError):
                exporter.validate(changed)
        changed = copy.deepcopy(corpus)
        changed['prefilter'] = '(NOT ' + changed['prefilter'] + ')'
        with self.assertRaises(ValueError):
            exporter.validate(changed)

    def test_selective_gate_cannot_drop_another_rules_only_anchor(self):
        changed = exporter.load()
        changed['rules']['rule_0028'] = "position(`host.name.idx`, 't') > 0"
        with self.assertRaisesRegex(ValueError, 'No selective anchor'):
            exporter.validate(changed)

    def test_empty_search_needle_is_not_a_valid_anchor(self):
        changed = exporter.load()
        changed['prefilter'] = changed['prefilter'].replace(
            'multiSearchAny(`event.action.idx`, [',
            "multiSearchAny(`event.action.idx`, ['', ",
        )
        with self.assertRaisesRegex(ValueError, 'Empty search needle'):
            exporter.validate(changed)


if __name__ == '__main__':
    unittest.main()
