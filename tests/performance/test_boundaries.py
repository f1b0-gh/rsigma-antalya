import unittest
from unittest.mock import patch
from services import ServiceError
from boundaries import qualify_windows


class BoundaryFailures(unittest.TestCase):
    def test_refusal_engine_error_and_wrong_result_stay_distinct(self):
        def convert(case, route, *args):
            if route == 'pysigma_ch':
                raise ValueError('unsupported correlation')
            return {'queries':['query'], 'route':route}
        def execute(service, case, route, compiled):
            if route == 'pysigma_esql':
                raise ServiceError('query failed')
            return [], {'wall_ns':1}
        with patch('boundaries.ingest'), patch('boundaries.convert',side_effect=convert), patch('boundaries.execute',side_effect=execute):
            report = qualify_windows(None,None)
        for probe in report.values():
            self.assertEqual(probe['pysigma_ch']['status'],'conversion_error')
            self.assertEqual(probe['pysigma_esql']['status'],'engine_error')
            self.assertEqual(probe['rsigma_ch']['status'],'semantic_mismatch')
            self.assertEqual(probe['rsigma_ch']['actual'],[])
            self.assertTrue(probe['rsigma_ch']['expected'])
