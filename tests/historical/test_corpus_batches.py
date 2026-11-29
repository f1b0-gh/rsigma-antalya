"""Input batching must conserve bytes and respect ownership on every exit."""
import hashlib
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from corpus_batches import input_batches


class Batches(unittest.TestCase):
    def setUp(self):
        base = Path(os.environ.get('RSIGMA_TEST_ROOT', Path(tempfile.gettempdir()) / 'rsigma-antalya'))
        base.mkdir(exist_ok=True)
        if base.is_symlink() or base.stat().st_uid != os.getuid():
            raise OSError('Test scratch root must be an owned directory')
        temporary = tempfile.TemporaryDirectory(prefix='corpus-batches-', dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.dataset = self.root / 'dataset'
        self.dataset.mkdir()
        self.payload = b'{"a":"\\u00e9"}\r\n{"a":2}\n{"a":3}'
        (self.dataset / 'events.ndjson').write_bytes(self.payload)
        self.manifest = {'rows': 3, 'sha256': hashlib.sha256(self.payload).hexdigest()}
        self.destination = self.root / 'batches'
        self.report = {}

    def inputs(self, rows=2, budget=4096):
        return input_batches(self.dataset, self.destination, self.manifest,
                             rows, budget, 0, self.report)

    def test_boundaries_preserve_exact_bytes_and_receipts(self):
        with self.inputs() as (folder, files, size):
            self.assertEqual(b''.join((folder / name).read_bytes() for name in files), self.payload)
            self.assertEqual(size, len(self.payload))
            self.assertEqual([part['rows'] for part in self.report['insertion_batches']], [2, 1])
            for part in self.report['insertion_batches']:
                data = (folder / part['file']).read_bytes()
                self.assertEqual(part['sha256'], hashlib.sha256(data).hexdigest())
                self.assertEqual(part['bytes'], len(data))
        self.assertFalse(self.destination.exists())
        self.assertEqual((self.dataset / 'events.ndjson').read_bytes(), self.payload)

    def test_changed_input_is_refused_before_use(self):
        (self.dataset / 'events.ndjson').write_bytes(self.payload.replace(b'2', b'4'))
        with self.assertRaises(ValueError):
            with self.inputs():
                self.fail('Changed input must not reach the consumer')
        self.assertFalse(self.destination.exists())

    def test_incorrect_row_count_is_refused_before_use(self):
        self.manifest['rows'] = 4
        with self.assertRaises(ValueError):
            with self.inputs():
                self.fail('Incomplete inventory must not reach the consumer')
        self.assertFalse(self.destination.exists())

    def test_consumer_failure_removes_only_owned_batches(self):
        with self.assertRaisesRegex(RuntimeError, 'consumer'):
            with self.inputs():
                raise RuntimeError('consumer failed')
        self.assertFalse(self.destination.exists())
        self.assertTrue((self.dataset / 'events.ndjson').is_file())

    def test_failed_container_cleanup_retains_its_inputs(self):
        with self.inputs():
            self.report['cleanup_error'] = 'container removal failed'
        self.assertTrue(self.destination.is_dir())
        self.assertEqual(self.report['retained_batch_directory'], str(self.destination))

    def test_existing_directory_is_never_deleted(self):
        self.destination.mkdir()
        sentinel = self.destination / 'keep'
        sentinel.write_text('existing work')
        with self.assertRaises(FileExistsError):
            with self.inputs():
                self.fail('Existing destination must be refused')
        self.assertEqual(sentinel.read_text(), 'existing work')

    def test_disk_budget_and_free_space_admission(self):
        with self.assertRaises(OSError):
            with self.inputs(budget=len(self.payload) - 1):
                self.fail('Insufficient budget must be refused')
        with patch('corpus_batches.shutil.disk_usage') as usage:
            usage.return_value.free = len(self.payload) - 1
            with self.assertRaises(OSError):
                with self.inputs():
                    self.fail('Insufficient free space must be refused')
        self.assertFalse(self.destination.exists())

    def test_zero_keeps_the_single_request_source(self):
        with self.inputs(rows=0) as (folder, files, size):
            self.assertEqual(folder, self.dataset)
            self.assertEqual(files, ['events.ndjson'])
            self.assertEqual(size, 0)
        self.assertFalse(self.destination.exists())

    def test_preparation_deadline_stops_between_parts(self):
        with patch('corpus_batches.time.monotonic', side_effect=[0, 2]):
            with self.assertRaises(TimeoutError):
                with input_batches(self.dataset, self.destination, self.manifest,
                                   1, 4096, 0, self.report, deadline=1):
                    self.fail('Expired preparation must not reach execution')
        self.assertEqual(self.report['copied_input_bytes'], len(self.payload.splitlines(keepends=True)[0]))
        self.assertEqual(len(self.report['insertion_batches']), 1)
        self.assertFalse(self.destination.exists())

    def test_copy_failure_preserves_completed_part_accounting(self):
        with patch('corpus_batches.shutil.disk_usage', side_effect=[
                SimpleNamespace(free=4096), SimpleNamespace(free=-1)]):
            with self.assertRaises(OSError):
                with self.inputs():
                    self.fail('Free-space loss must not reach execution')
        copied = b''.join(self.payload.splitlines(keepends=True)[:2])
        self.assertEqual(self.report['copied_input_bytes'], len(copied))
        self.assertEqual(self.report['insertion_batches'][0]['sha256'], hashlib.sha256(copied).hexdigest())
        self.assertFalse(self.destination.exists())

    def test_excessive_request_count_is_refused_before_copying(self):
        self.manifest['rows'] = 1001
        with self.assertRaisesRegex(ValueError, '1000 insertion requests'):
            with self.inputs(rows=1):
                self.fail('Unbounded SQL and file inventories must be refused')
        self.assertFalse(self.destination.exists())
