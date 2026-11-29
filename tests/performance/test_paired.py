import unittest
from unittest.mock import patch
from cases import CASES
from execution import SemanticMismatch
import paired


class Paired(unittest.TestCase):
    def setUp(self):
        self.case = next(c for c in CASES if c.name == 'numeric')
        self.queries = {'old': ('rsigma_ch', {'queries': ['old']}),
                        'new': ('rsigma_ch', {'queries': ['new']}),
                        'pysigma': ('pysigma_ch', {'queries': ['py']})}

    def test_rotates_queries_and_excludes_warmups(self):
        seen = []
        def execute(service, case, route, item):
            seen.append(item['queries'][0])
            return 3, {'wall_ns': len(seen)}
        with patch('paired.execute', side_effect=execute):
            result = paired.measure(None, self.case, self.queries, 3, 2, 3)
        self.assertEqual(seen[:9], ['old','new','py','new','py','old','py','old','new'])
        self.assertEqual([len(x) for x in result['samples'].values()], [3,3,3])
        self.assertEqual(result['queries'], self.queries)

    def test_wrong_result_aborts_even_during_warmup(self):
        with patch('paired.execute', return_value=(2, {'wall_ns': 1})):
            with self.assertRaises(SemanticMismatch):
                paired.measure(None, self.case, self.queries, 3, 1, 7)

    def test_duplicate_and_missing_identities_are_rejected(self):
        for actual in ([1,1], [1], [1,3]):
            with self.subTest(actual=actual), patch('paired.execute', return_value=(actual, {'wall_ns': 1})):
                with self.assertRaises(SemanticMismatch):
                    paired.measure(None, self.case, self.queries, [1,2], 0, 1)

    def test_invalid_bounds_do_not_execute(self):
        with patch('paired.execute') as execute:
            with self.assertRaises(ValueError):
                paired.measure(None, self.case, self.queries, 3, 0, 0)
            execute.assert_not_called()

class PairedWorkflow(unittest.TestCase):
    def test_control_data_is_reloaded_after_window_probes(self):
        import json
        import tempfile
        from pathlib import Path
        from cases import BASE, expected
        from conversion import ROUTES
        import run
        class Service:
            rows = 0
            def __init__(self, output): pass
            def __enter__(self): return self
            def __exit__(self, *exc): pass
        service = Service(None)
        def ingest(s, size):
            s.rows = size
            return {'rows':size}
        def windows(s, binary):
            s.rows = 2
            return {'two_buckets': {r:{'status':'equivalent'} for r in ROUTES}}
        def execute(s, case, route, compiled, identities=False):
            if identities:
                return (list(case.ids) if s.rows == len(BASE) else []), {'wall_ns':1}
            return expected(case, s.rows), {'wall_ns':1}
        compiled = {'queries':['SELECT * FROM events'],'warnings':[],'samples_ns':[1],'settings':[]}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root/'driver'; binary.write_bytes(b'fixture')
            baseline = root/'baseline.json'
            baseline.write_text(json.dumps({'numeric':{'rsigma_ch':compiled}}))
            with patch('sys.argv', ['run.py','--output',str(root/'out'),'--rust',str(binary),'--sizes','','--paired-baseline',str(baseline)]), patch('run.Services',return_value=service), patch('run.convert',return_value=compiled), patch('run.ingest',side_effect=ingest), patch('run.qualify_windows',side_effect=windows), patch('run.execute',side_effect=execute), patch('run.query_plans',return_value={}):
                run.main()
            report = json.loads((root/'out/report.json').read_text())
            self.assertTrue(report['complete'])
            self.assertEqual(report['paired_control_ingest']['rows'],len(BASE))

class ScaledFailureReport(unittest.TestCase):
    def test_wrong_scaled_result_is_semantic_not_an_engine_error(self):
        import json
        import tempfile
        from pathlib import Path
        from cases import expected
        from conversion import ROUTES
        import run
        class Service:
            measuring = False
            rows = 8
            def __enter__(self): return self
            def __exit__(self, *exc): pass
        service = Service()
        def windows(*args):
            service.measuring = True
            return {'two_buckets': {r:{'status':'equivalent'} for r in ROUTES}}
        def execute(s, case, route, compiled, identities=False):
            expects_count = route == 'rsigma_ch' and case.kind == 'detection' and not identities
            self.assertEqual(compiled['result_shape'], 'detection_count' if expects_count else 'rows')
            if identities:
                return list(case.ids), {'wall_ns':1}
            value = expected(case,8)
            if s.measuring and case.name == 'numeric' and route == 'rsigma_ch':
                value += 1
            return value, {'wall_ns':1}
        def convert(*args, direct_count=False):
            return {'queries':['query'], 'warnings':[], 'samples_ns':[1], 'settings':[],
                    'result_shape':'detection_count' if direct_count else 'rows'}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); binary=root/'driver'; binary.write_bytes(b'fixture')
            with patch('sys.argv',['run.py','--output',str(root/'out'),'--rust',str(binary),'--sizes','8','--warmups','0','--repeats','1']), patch('run.Services',return_value=service), patch('run.convert',side_effect=convert), patch('run.ingest',return_value={'rows':8}), patch('run.qualify_windows',side_effect=windows), patch('run.execute',side_effect=execute):
                with self.assertRaises(RuntimeError):
                    run.main()
            report=json.loads((root/'out/report.json').read_text())
            result=report['scales'][0]['measurements']['numeric']['rsigma_ch']
            self.assertEqual(result['status'],'semantic_mismatch')
            self.assertEqual(result['actual'],4)
            self.assertEqual(result['expected'],3)
            self.assertFalse(report['complete'])
