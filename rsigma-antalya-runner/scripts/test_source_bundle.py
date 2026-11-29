"""Regression checks for the candidate's relocatable source acquisition."""
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
import zipfile
import stat


class BundleTests(unittest.TestCase):
    def setUp(self):
        script = Path(__file__).with_name('source_bundle.py')
        self.assertTrue(script.exists(), 'maintained source bundle tool is missing')
        spec = importlib.util.spec_from_file_location('bundle', script)
        self.bundle = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.bundle)
        parent = Path('/tmp/rsigma-antalya-runner')
        parent.mkdir(mode=0o700, exist_ok=True)
        self.assertFalse(parent.is_symlink())
        self.assertEqual(parent.stat().st_uid, os.getuid())
        self.temp = tempfile.TemporaryDirectory(prefix='source-bundle-test-', dir=parent)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = self.root / 'source'
        package = self.source / 'crates' / 'example'
        (package / 'src').mkdir(parents=True)
        (package / 'src/lib.rs').write_text('pub fn value() -> u8 { 7 }\n')
        (package / 'Cargo.toml').write_text('[package]\nname="example"\nversion="0.1.0"\nedition="2021"\n')
        (self.source / 'Cargo.toml').write_text('[workspace]\nmembers=["crates/example"]\n')
        (self.source / 'LICENSE').write_text('Fixture license\n')
        (package / '.local').mkdir()
        (package / '.local/secret').write_text('must not ship')
        self.metadata = self.root / 'metadata.json'
        self.metadata.write_text(json.dumps({'packages': [{'name': 'example', 'version': '0.1.0', 'source': None, 'manifest_path': str(package / 'Cargo.toml')}]}))
        self.roots = {'example-root': str(self.source)}
        self.selection = {'example-root/' + p.relative_to(self.source).as_posix(): self.bundle.sha(p.read_bytes()) for p in self.source.rglob('*') if p.is_file() and '.local' not in p.parts}

    def test_restore_verifies_content_and_preserves_source_layout(self):
        release = self.root / 'release'
        manifest = self.bundle.pack(self.roots, [self.metadata], release, self.selection)
        restored = self.root / 'restored'
        self.bundle.restore(release, restored)
        self.assertEqual((restored / 'example-root/crates/example/src/lib.rs').read_text(), 'pub fn value() -> u8 { 7 }\n')
        self.assertEqual((restored / 'example-root/LICENSE').read_text(), 'Fixture license\n')
        self.assertFalse((restored / 'example-root/crates/example/.local').exists())
        self.assertGreater(len(manifest['files']), 2)
        with self.assertRaises(FileExistsError):
            self.bundle.restore(release, restored)
        with self.assertRaises(FileExistsError):
            self.bundle.pack(self.roots, [self.metadata], release, self.selection)

    def test_archive_corruption_is_rejected_before_extraction(self):
        release = self.root / 'release'
        self.bundle.pack(self.roots, [self.metadata], release, self.selection)
        archive = release / 'sources.zip'
        with archive.open('ab') as stream:
            stream.write(b'corrupt')
        destination = self.root / 'restored'
        with self.assertRaises(ValueError):
            self.bundle.restore(release, destination)
        self.assertFalse(destination.exists())

    def test_ignored_credentials_are_not_selected(self):
        package = self.source / 'crates/example'
        (package / '.cargo').mkdir()
        (package / '.cargo/credentials.toml').write_text('test-token')
        (package / '.gitignore').write_text('.cargo/credentials.toml\n')
        manifest = self.bundle.pack(self.roots, [self.metadata], self.root / 'release', self.selection)
        self.assertFalse(any('credentials' in name for name in manifest['files']))

    def test_conflicting_paths_leave_no_destination(self):
        release = self.root / 'release'
        manifest = self.bundle.pack(self.roots, [self.metadata], release, self.selection)
        with zipfile.ZipFile(release / 'sources.zip', 'w') as archive:
            manifest['files'] = {}
            for name in ('example-root/a', 'example-root/a/b'):
                info = zipfile.ZipInfo(name)
                info.external_attr = (stat.S_IFREG | 0o644) << 16
                archive.writestr(info, b'x')
                manifest['files'][name] = {'sha256': self.bundle.sha(b'x'), 'bytes': 1, 'executable': False}
        manifest['archive_sha256'] = self.bundle.sha((release / 'sources.zip').read_bytes())
        (release / 'manifest.json').write_text(json.dumps(manifest))
        destination = self.root / 'restored'
        with self.assertRaises(ValueError):
            self.bundle.restore(release, destination)
        self.assertFalse(destination.exists())

    def test_linked_sources_are_rejected(self):
        (self.source / 'crates/example/src/link.rs').symlink_to(self.source / 'LICENSE')
        self.selection['example-root/crates/example/src/link.rs'] = self.bundle.sha((self.source / 'LICENSE').read_bytes())
        with self.assertRaises(ValueError):
            self.bundle.pack(self.roots, [self.metadata], self.root / 'release', self.selection)

    def test_reviewed_source_mutation_is_rejected(self):
        (self.source / 'crates/example/src/lib.rs').write_text('changed')
        with self.assertRaisesRegex(ValueError, 'fingerprint mismatch'):
            self.bundle.pack(self.roots, [self.metadata], self.root / 'release', self.selection)
        self.assertFalse((self.root / 'release').exists())

    def test_declared_package_manifest_is_required(self):
        selection = {'example-root/LICENSE': self.selection['example-root/LICENSE']}
        with self.assertRaises(ValueError):
            self.bundle.pack(self.roots, [self.metadata], self.root / 'release', selection)
        self.assertFalse((self.root / 'release').exists())

    def test_unselected_root_is_rejected(self):
        with self.assertRaises(ValueError):
            self.bundle.pack({'wrong-root': str(self.root / 'missing')}, [self.metadata], self.root / 'release', self.selection)


if __name__ == '__main__':
    unittest.main()
