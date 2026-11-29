"""Generated build artifacts are not source evidence."""

from pathlib import Path
import tempfile
import unittest
from run import source_hashes


class Metadata(unittest.TestCase):
    def test_build_outputs_are_not_read_as_sources(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "tests" / "performance"
            (source / "src").mkdir(parents=True)
            (source / "target").mkdir()
            guide = root / "docs" / "qualification" / "performance.md"
            guide.parent.mkdir(parents=True)
            guide.write_text("benchmark protocol")
            (source / "run.py").write_text("source")
            (source / "src" / "main.rs").write_text("rust")
            (source / "target" / "large.bin").write_text("not source")
            values = source_hashes(root, source)
            self.assertEqual(
                set(values),
                {"tests/performance/run.py", "tests/performance/src/main.rs",
                 "docs/qualification/performance.md"},
            )


if __name__ == "__main__":
    unittest.main()
