import unittest


class ReadPinCounters(unittest.TestCase):
    def test_gate_needs_matching_results_and_actual_catalogue_and_file_counters(self):
        from iceberg_read_pin import require_counters
        cases=[dict(route='catalogue',query_id='a',schema_query_id='s',files=2),
               dict(route='pin',query_id='b',schema_query_id='t',files=1)]
        counters={'status':'available','rows':[
            ['a',0,0,0,0,{'DataLakeRestCatalogGetTableMetadata':1,'EngineFileLikeReadFiles':2,'ParquetReadRowGroups':2}],
            ['s',0,0,0,0,{'DataLakeRestCatalogGetTableMetadata':1}],
            ['b',0,0,0,0,{'EngineFileLikeReadFiles':1,'ParquetReadRowGroups':1}],
            ['t',0,0,0,0,{}]]}
        require_counters(counters,cases)
        import copy
        for row,key in [(0,'DataLakeRestCatalogGetTableMetadata'),(1,'DataLakeRestCatalogGetTableMetadata'),(2,'EngineFileLikeReadFiles')]:
            changed=copy.deepcopy(counters);changed['rows'][row][5][key]=0
            with self.assertRaises(ValueError):require_counters(changed,cases)
        changed=copy.deepcopy(counters);changed['rows'][2][5]['DataLakeRestCatalogGetTableMetadata']=1
        with self.assertRaises(ValueError):require_counters(changed,cases)
        with self.assertRaises(ValueError):require_counters({'status':'available','rows':[]},cases)

    def test_immutable_setting_control_requires_the_specific_engine_refusal(self):
        from iceberg_read_pin import require_immutable_setting_refusal
        from harness import EngineError
        message="Antalya HTTP 501: Code: 48. DB::Exception: Alter of type 'MODIFY_SETTING' is not supported by Iceberg storage. (NOT_IMPLEMENTED)"
        def failing(text):
            def execute():raise EngineError(text)
            return execute
        require_immutable_setting_refusal(failing(message))
        for bad in ('timeout',message.replace('48.','60.'),message.replace('MODIFY_SETTING','DROP_COLUMN')):
            with self.assertRaises(EngineError):require_immutable_setting_refusal(failing(bad))
        with self.assertRaises(ValueError):require_immutable_setting_refusal(lambda:None)
