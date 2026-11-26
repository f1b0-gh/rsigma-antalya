"""Service failures must retain provenance and a structured incomplete report."""
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import run
import run_host
import run_iceberg

class UnavailableService(RuntimeError):
    pass

class MissingServices:
    def __init__(self,output):pass
    def __enter__(self):raise UnavailableService('deliberate startup refusal')
    def __exit__(self,*error):return False

class EntrypointTests(unittest.TestCase):
    def test_all_campaigns_retain_startup_refusal_and_sources(self):
        for module in (run,run_host,run_iceberg):
            with self.subTest(module=module.__name__), tempfile.TemporaryDirectory() as path:
                root=Path(path);binary=root/'converter';binary.write_bytes(b'fixture')
                args=SimpleNamespace(output=root/'results',rust=binary,hybrid=binary,sessions=1,
                                     ids='1',sizes='8',warmups=0,repeats=1)
                with patch.object(module,'Services',MissingServices):
                    with self.assertRaises(UnavailableService):module.run(args)
                report=json.loads((args.output/'report.json').read_text())
                self.assertFalse(report['complete'])
                self.assertEqual(report['failure']['causes'][0]['type'],'UnavailableService')
                self.assertTrue((args.output/'sources'/'harness.py').exists())

if __name__=='__main__':unittest.main()
