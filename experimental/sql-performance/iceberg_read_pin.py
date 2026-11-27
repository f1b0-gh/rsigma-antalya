"""Admission gates for the explicit-metadata read route (not authorization)."""


def require_counters(counters, cases):
    if counters.get('status') != 'available':
        raise ValueError('Read-pin query counters unavailable')
    rows={r[0]:r[5] for r in counters.get('rows',[]) if len(r)==6 and isinstance(r[5],dict)}
    for case in cases:
        if case['route'] not in ('catalogue','pin'):
            raise ValueError('Unknown read-pin route')
        for key in ('query_id','schema_query_id'):
            events=rows.get(case[key])
            if events is None:
                raise ValueError('Missing read-pin query counters')
            expected=1 if case['route']=='catalogue' else 0
            if events.get('DataLakeRestCatalogGetTableMetadata',0)!=expected:
                raise ValueError('Unexpected engine catalogue request count')
        events=rows[case['query_id']]
        if events.get('EngineFileLikeReadFiles',0)!=case['files'] or events.get('ParquetReadRowGroups',0)!=case['files']:
            raise ValueError('Unexpected read-pin physical file access')


def require_immutable_setting_refusal(execute):
    from harness import EngineError
    try:
        execute()
    except EngineError as error:
        text=str(error)
        required=('Antalya HTTP 501:', 'Code: 48.', "Alter of type 'MODIFY_SETTING'", 'Iceberg storage', '(NOT_IMPLEMENTED)')
        if not all(value in text for value in required):raise
        return {'status':'expected_refusal','code':48,'reason':'Iceberg MODIFY_SETTING unsupported on the pinned build'}
    raise ValueError('Expected the pinned Iceberg MODIFY_SETTING refusal')
