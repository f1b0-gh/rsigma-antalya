import tempfile
from pathlib import Path
import subprocess
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from iceberg import Iceberg

class CleanupTests(unittest.TestCase):
    def test_cleanup_continues_after_timeout_and_removes_owned_volumes(self):
        with tempfile.TemporaryDirectory() as path:
            fixture=Iceberg(SimpleNamespace(prefix='rsigma-test'),None,path)
            fixture.names=['first','second']
            calls=[]
            def remove(args,**kwargs):
                calls.append(args)
                if args[-1]=='second':raise subprocess.TimeoutExpired(args,30)
                return SimpleNamespace(returncode=0,stderr='')
            with patch('iceberg.subprocess.run',remove):
                with self.assertRaises(RuntimeError):fixture.__exit__()
            self.assertEqual([c[-1] for c in calls],['second','first'])
            self.assertTrue(all('-v' in c for c in calls))
            self.assertIn('TimeoutExpired',(Path(path)/'iceberg-cleanup.json').read_text())

if __name__=='__main__':unittest.main()
