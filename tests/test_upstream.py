"""Exercise preparation with real local Git/Jujutsu repositories, without network."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / 'scripts/upstream.py'


class UpstreamTests(unittest.TestCase):
    def setUp(self):
        parent = Path(os.environ.get('RSIGMA_TEST_TMP', '/tmp/rsigma/upstream-tests'))
        parent.mkdir(parents=True, exist_ok=True)
        if parent.is_symlink() or parent.stat().st_uid != os.getuid():
            raise RuntimeError('test temporary parent must be owned and not a symlink')
        self.tmp = tempfile.TemporaryDirectory(dir=parent)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.source = self.root / 'source'
        self.source.mkdir()
        self.git('init', '-q')
        self.git('config', 'user.email', 'test@example.invalid')
        self.git('config', 'user.name', 'Test')
        (self.source / 'value').write_text('upstream\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'base')
        self.base = self.git('rev-parse', 'HEAD').strip()
        (self.source / 'value').write_text('ours\n')
        patch = self.git('diff', '--binary').encode()
        self.git('add', '.')
        tree = self.git('write-tree').strip()
        (self.root / 'change.patch').write_bytes(patch)
        self.lock = self.root / 'upstream.lock.json'
        self.data = dict(schema=1, repository=str(self.source), revision=self.base,
                         tree=tree, patches=[dict(path='change.patch', sha256=hashlib.sha256(patch).hexdigest())])
        self.save()
        self.destination = self.root / 'prepared'

    def git(self, *args):
        return subprocess.check_output(['git', '-C', str(self.source), *args], text=True)

    def save(self):
        self.lock.write_text(json.dumps(self.data))

    def prepare(self, ok=True, env=None):
        result = subprocess.run([sys.executable, str(SCRIPT), 'prepare', '--lock', str(self.lock),
                                 '--destination', str(self.destination)], capture_output=True, text=True, env=env)
        if ok:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        else:
            self.assertNotEqual(result.returncode, 0)
        return result

    def test_prepare_replays_patch_and_is_idempotent(self):
        self.prepare()
        self.assertEqual((self.destination / 'value').read_text(), 'ours\n')
        self.assertEqual((self.destination / '.jj').is_dir(), shutil.which('jj') is not None)
        self.prepare()

    def test_git_only_install_verifies_pin_and_preserves_existing_work(self):
        bin_dir = self.root / 'bin'
        bin_dir.mkdir()
        (bin_dir / 'git').symlink_to(shutil.which('git'))
        git_only = dict(os.environ, PATH=str(bin_dir))
        self.prepare(env=git_only)
        self.assertFalse((self.destination / '.jj').exists())
        tree = subprocess.check_output(['git', '-C', self.destination, 'rev-parse', 'HEAD^{tree}'], text=True)
        self.assertEqual(tree.strip(), self.data['tree'])
        self.prepare(env=git_only)
        (self.destination / 'value').write_text('local edit\n')
        self.prepare(ok=False, env=git_only)
        self.assertEqual((self.destination / 'value').read_text(), 'local edit\n')

    def test_dirty_checkout_is_preserved(self):
        self.prepare()
        (self.destination / 'value').write_text('in progress\n')
        self.prepare(ok=False)
        self.assertEqual((self.destination / 'value').read_text(), 'in progress\n')

    def test_untracked_work_is_preserved(self):
        self.prepare()
        (self.destination / 'new').write_text('work\n')
        self.prepare(ok=False)
        self.assertEqual((self.destination / 'new').read_text(), 'work\n')

    def test_bad_hash_does_not_create_checkout(self):
        (self.root / 'change.patch').write_text('tampered')
        self.prepare(ok=False)
        self.assertFalse(self.destination.exists())

    def test_wrong_result_tree_does_not_create_checkout(self):
        self.data['tree'] = '0' * 40
        self.save()
        self.prepare(ok=False)
        self.assertFalse(self.destination.exists())

    def test_existing_directory_is_not_replaced(self):
        self.destination.mkdir()
        (self.destination / 'work').write_text('keep')
        self.prepare(ok=False)
        self.assertEqual((self.destination / 'work').read_text(), 'keep')

    def test_patch_path_cannot_escape_lock_directory(self):
        self.data['patches'][0]['path'] = '../outside.patch'
        self.save()
        self.prepare(ok=False)
        self.assertFalse(self.destination.exists())

    def test_changed_pin_refuses_old_checkout(self):
        self.prepare()
        self.data['tree'] = '0' * 40
        self.save()
        self.prepare(ok=False)
        self.assertEqual((self.destination / 'value').read_text(), 'ours\n')

    @unittest.skipUnless(shutil.which('jj'), 'patch export requires Jujutsu')
    def test_export_round_trip_includes_new_files(self):
        self.prepare()
        (self.destination / 'value').write_text('improved\n')
        (self.destination / 'added').write_text('new functionality\n')
        parser = Path('crates/rsigma-parser/src/new file.rs')
        (self.destination / parser).parent.mkdir(parents=True)
        (self.destination / parser).write_text('// parser change\n')
        output = self.root / 'exported'
        result = subprocess.run(['python3', str(SCRIPT), 'export', '--lock', str(self.lock),
                                 '--checkout', str(self.destination), '--revision', self.base,
                                 '--output', str(output)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.lock = output / 'upstream.lock.json'
        patches = json.loads(self.lock.read_text())['patches']
        self.assertEqual([Path(entry['path']).stem for entry in patches],
                         ['0001-workspace', '0010-parser-and-ir'])
        self.destination = self.root / 'replayed'
        self.prepare()
        self.assertEqual((self.destination / 'value').read_text(), 'improved\n')
        self.assertEqual((self.destination / 'added').read_text(), 'new functionality\n')
        self.assertEqual((self.destination / parser).read_text(), '// parser change\n')
        commits = subprocess.check_output(
            ['git', '-C', self.destination, 'log', '--reverse', '--format=%s',
             self.base + '..rsigma-antalya'], text=True)
        self.assertEqual(commits.splitlines(), ['0001-workspace', '0010-parser-and-ir'])

    def test_export_refuses_existing_output(self):
        self.prepare()
        output = self.root / 'exported'
        output.mkdir()
        (output / 'work').write_text('keep')
        result = subprocess.run(['python3', str(SCRIPT), 'export', '--lock', str(self.lock),
                                 '--checkout', str(self.destination), '--revision', self.base,
                                 '--output', str(output)], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((output / 'work').read_text(), 'keep')

    @unittest.skipUnless(shutil.which('jj'), 'patch export requires Jujutsu')
    def test_export_rejects_unsnapshotted_large_file(self):
        self.prepare()
        (self.destination / 'large').write_bytes(b'x' * (3 * 1024 * 1024))
        output = self.root / 'exported'
        result = subprocess.run(['python3', str(SCRIPT), 'export', '--lock', str(self.lock),
                                 '--checkout', str(self.destination), '--revision', self.base,
                                 '--output', str(output)], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0, 'must not silently omit a source file')
        self.assertFalse(output.exists())
        self.assertEqual((self.destination / 'large').stat().st_size, 3 * 1024 * 1024)

    @unittest.skipUnless(shutil.which('jj'), 'patch export requires Jujutsu')
    def test_export_rejects_base_absent_from_declared_upstream(self):
        self.prepare()
        local_base = subprocess.check_output(['git', '-C', str(self.destination),
                                               'rev-parse', 'HEAD'], text=True).strip()
        output = self.root / 'exported'
        result = subprocess.run(['python3', str(SCRIPT), 'export', '--lock', str(self.lock),
                                 '--checkout', str(self.destination), '--revision', local_base,
                                 '--output', str(output)], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0, 'local overlay is not an upstream pin')
        self.assertFalse(output.exists())


if __name__ == '__main__':
    unittest.main()
