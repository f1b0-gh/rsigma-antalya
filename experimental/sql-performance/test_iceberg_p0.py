import unittest


class LayoutTests(unittest.TestCase):
    def test_layouts_preserve_complete_multitenant_late_events(self):
        from iceberg_p0 import events, layout
        rows = events(8192)
        expected = sorted(rows, key=lambda r: r['id'])
        for name in ('arrival', 'time', 'tenant'):
            files = layout(rows, name, 4)
            self.assertEqual(sorted([r for f in files for r in f], key=lambda r:r['id']), expected)
        self.assertTrue(any(r['micros'] < 0 for r in rows))
        self.assertEqual({r['tenant'] for r in rows}, {'a', 'b'})
        self.assertNotEqual(rows, sorted(rows, key=lambda r:r['micros']))
        time_files = layout(rows, 'time', 4)
        self.assertTrue(all(max(r['micros'] for r in a) <= min(r['micros'] for r in b) for a,b in zip(time_files,time_files[1:])))


class SummaryTests(unittest.TestCase):
    def test_summary_pruning_is_conservative_and_signed(self):
        from iceberg_p0 import can_prune_manifest
        meta = dict(content=0, transform='day', lower=-2, upper=-1, contains_null=False, spec_matches=True)
        self.assertTrue(can_prune_manifest(meta, 0, 1))
        self.assertFalse(can_prune_manifest(meta, -1, 1))
        self.assertFalse(can_prune_manifest(meta, -86400000000, 0))
        for overrides in ({'content':1}, {'lower':None}, {'upper':None}, {'contains_null':True}, {'spec_matches':False}, {'transform':'bucket[8]'}, {'lower':1,'upper':-1}):
            self.assertFalse(can_prune_manifest(dict(meta, **overrides), 0, 1))

    def test_summary_pruning_retains_every_matching_partition(self):
        from iceberg_p0 import can_prune_manifest
        for transform,unit in [('identity',1),('hour',3600000000),('day',86400000000)]:
            for start in (-2*unit-1,-unit,-1,0,1,unit,2*unit+1):
                for end in (start+1,start+unit,start+2*unit):
                    for lo,hi in [(-3,-2),(-1,0),(0,1),(2,3)]:
                        meta=dict(content=0,transform=transform,lower=lo,upper=hi,contains_null=False,spec_matches=True)
                        selected=[t for t in (start,end-1) if lo<=t//unit<=hi]
                        if selected:self.assertFalse(can_prune_manifest(meta,start,end))


class WriterFixtureTests(unittest.TestCase):
    def test_fixture_writes_required_negative_microsecond_clock(self):
        import importlib.util
        if importlib.util.find_spec('pyarrow') is None:
            self.skipTest('requires optional PyArrow fixture writer')
        import tempfile
        from pathlib import Path
        import pyarrow.parquet as pq
        from iceberg_p0 import events
        from run_iceberg_p0 import write_file
        with tempfile.TemporaryDirectory(prefix='rsigma-p0-test-') as directory:
            file=Path(directory)/'fixture.parquet'
            rows=events(4096)
            result=write_file(file,rows)
            self.assertGreater(result['bytes'],0)
            meta=pq.read_metadata(file)
            self.assertEqual(meta.num_rows,len(rows))
            self.assertEqual(meta.row_group(0).column(1).statistics.null_count,0)
            self.assertFalse(pq.read_schema(file).field('ts').nullable)

class QualificationGateTests(unittest.TestCase):
    def test_removed_table_requires_specific_unknown_table_refusal(self):
        from iceberg_p0 import require_removed_table_refusal
        from harness import EngineError
        table='exp_ice.logs.time'
        def fail(message):
            def execute():raise EngineError(message)
            return execute
        expected="Antalya HTTP 404: Code: 60. Unknown table 'exp_ice.logs.time' (UNKNOWN_TABLE)"
        self.assertEqual(require_removed_table_refusal(fail(expected),table)['status'],'refused')
        with self.assertRaises(ValueError):require_removed_table_refusal(lambda:[],table)
        for message in ('timeout','Antalya HTTP 403: forbidden',expected.replace(table,'other.table')):
            with self.assertRaises(EngineError):require_removed_table_refusal(fail(message),table)

    def test_producer_requires_the_actual_file_pruning(self):
        import copy
        from iceberg_p0 import require_producer_pruning
        ids=['narrow','crossing','broad']
        rows=[[name,0,0,0,0,dict(IcebergMinMaxIndexPrunedFiles=p,EngineFileLikeReadFiles=f,ParquetReadRowGroups=f)] for name,p,f in zip(ids,(3,2,0),(1,2,4))]
        counters=dict(status='available',rows=rows)
        require_producer_pruning(counters,ids)
        for key in ('IcebergMinMaxIndexPrunedFiles','EngineFileLikeReadFiles','ParquetReadRowGroups'):
            bad=copy.deepcopy(counters);bad['rows'][0][5][key]=0
            with self.assertRaises(ValueError):require_producer_pruning(bad,ids)
        with self.assertRaises(ValueError):require_producer_pruning(dict(status='available',rows=[]),ids)

    def test_unknown_null_flag_and_invalid_partition_domain_retain(self):
        from iceberg_p0 import can_prune_manifest, summary_null_flag
        for raw in (None,'',2):self.assertIsNone(summary_null_flag(raw))
        for raw in (False,0):self.assertIs(summary_null_flag(raw),False)
        for raw in (True,1):self.assertIs(summary_null_flag(raw),True)
        for transform in ('hour','day'):
            for bound in (-(1<<31)-1,1<<31,(1<<63)-1):
                s=dict(content=0,spec_matches=True,contains_null=False,transform=transform,lower=bound,upper=bound)
                self.assertFalse(can_prune_manifest(s,0,1))
