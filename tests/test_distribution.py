"""Check that a clean source distribution includes its compiled test fixtures."""
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]


class DistributionTests(unittest.TestCase):
    def test_compile_time_fixture_files_are_present_and_not_ignored(self):
        fixtures = []
        for source in (ROOT / 'rsigma-antalya-runner').rglob('*.rs'):
            if 'target' in source.relative_to(ROOT).parts:
                continue
            for match in re.finditer(r'include_(?:bytes|str)!\s*\(\s*"([^"]+)"', source.read_text()):
                fixture = (source.parent / match.group(1)).resolve()
                fixtures.append(fixture)
                with self.subTest(fixture=fixture.relative_to(ROOT)):
                    self.assertTrue(fixture.is_file(), f'Missing compiled fixture: {fixture}')
                    status = subprocess.run(['git', 'check-ignore', '--quiet', '--no-index', str(fixture)], cwd=ROOT)
                    self.assertEqual(status.returncode, 1, f'Fixture ignored by Git: {fixture}')
        self.assertGreaterEqual(len(fixtures), 3)


if __name__ == '__main__':
    unittest.main()
