#!/usr/bin/env python3
"""Query-scoped spill diagnostics on actual exported runner SQL in owned fixtures.

Full results and contributions are checked on every execution. This measures
HTTP/JSON data queries, not Arrow/source admission or completion verification.
No production settings are changed. OOM refusals receive no successful timing.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

PROFILES = {
    'engine_default': {'max_bytes_before_external_group_by':'0','max_bytes_ratio_before_external_group_by':'0.5'},
    'spill128m': {'max_bytes_before_external_group_by':'134217728','max_bytes_ratio_before_external_group_by':'0'},
    'spill256m': {'max_bytes_before_external_group_by':'268435456','max_bytes_ratio_before_external_group_by':'0'},
    'ratio80': {'max_bytes_before_external_group_by':'0','max_bytes_ratio_before_external_group_by':'0.8'},
    'no_spill': {'max_bytes_before_external_group_by':'0','max_bytes_ratio_before_external_group_by':'0'},
}


def admit(data, rows):
    expected_groups = (rows + 1023)//1024
    if len(data) != expected_groups*3:
        raise ValueError('Incomplete correlation output')
    seen = set()
    for row in data:
        group = row['User']
        if not isinstance(group,str) or not group.startswith('g'):
            raise ValueError('Invalid group')
        group = int(group[1:])
        member = int(row['__rsigma_batch_rule'])
        if not 0 <= group < expected_groups or member not in (0,1,2) or (group,member) in seen:
            raise ValueError('Invalid/duplicate member occurrence')
        seen.add((group,member))
        expected = [('selected', f'{n:08}', 100000000) for n in range(group*1024,min((group+1)*1024,rows),32)]
        evidence = row['__rsigma_contributions']
        actual = [(v['detection'],v['event_id'],int(v['timestamp'])) if isinstance(v,dict)
                  else (v[0],v[1],int(v[2])) for v in evidence]
        count = len(expected) if member == 0 else min(2,len(expected))
        if (int(row['correlation_bucket']) != 100000000 or actual != expected
                or int(row['event_count']) != count or int(row['value_count']) != count):
            raise ValueError('Correlation metric/evidence mismatch')


def execute(query, profile, rows):
    query_id = str(uuid.uuid4())
    settings = dict(query['settings'], **PROFILES[profile], query_id=query_id)
    settings.update({'param_'+key:str(value) for key,value in query['parameters'].items()})
    request = urllib.request.Request(os.environ['ANTALYA_TEST_URL']+'?'+urllib.parse.urlencode(settings),
        data=(query['sql']+' FORMAT JSON').encode(),
        headers={'Authorization':'Bearer '+os.environ['ANTALYA_TEST_TOKEN']})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    start = time.perf_counter_ns()
    try:
        with opener.open(request,timeout=60) as response:
            body = response.read(32*1024**2+1)
        if len(body)>32*1024**2:
            raise ValueError('Diagnostic response exceeds bound')
        result = json.loads(body)
    except urllib.error.HTTPError as error:
        detail = error.read(16384).decode(errors='replace')
        if 'MEMORY_LIMIT_EXCEEDED' not in detail:
            raise
        return {'query_id':query_id,'refused':'memory_limit','detail':detail}
    wall_ns = time.perf_counter_ns()-start
    admit(result['data'],rows)
    return {'query_id':query_id,'wall_ns':wall_ns,'response_bytes':len(body)}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report',required=True,type=Path)
    parser.add_argument('--output',required=True,type=Path)
    args=parser.parse_args()
    container=os.environ['ANTALYA_TEST_CONTAINER']
    if not re.fullmatch(r'antalya-rs-[0-9a-f]{12}',container):
        raise ValueError('Expected owned fixture')
    args.output.mkdir(exist_ok=False)
    report=json.loads(args.report.read_text())
    if not report['complete']:
        raise ValueError('Require a successfully validated runner report')
    query=report['plans']['iceberg']['queries']['shared']
    record={'complete':False,'query':query,'profiles':PROFILES,'samples':[],'rows':report['rows']}
    def save():
        (args.output/'report.json').write_text(json.dumps(record,indent=2)+'\n')
    save()
    try:
        # Attribute terminal-proof overhead independently of the data SELECT.
        controls_sql = "SYSTEM FLUSH LOGS; SELECT query,type,exception_code,count() AS calls,quantileExact(0.5)(query_duration_ms) AS median_ms,max(query_duration_ms) AS max_ms FROM system.query_log WHERE type != 'QueryStart' AND initial_user='fixture' AND (startsWith(query,'SYSTEM FLUSH LOGS') OR startsWith(query,'SELECT countIf(type =')) GROUP BY query,type,exception_code FORMAT JSON"
        controls = subprocess.run(['docker','exec','-i',container,
                                   'clickhouse-client','--multiquery'],input=controls_sql,
                                  text=True,capture_output=True,check=True,timeout=30)
        (args.output/'runner-control-counters.json').write_text(controls.stdout)
        with ThreadPoolExecutor(max_workers=2) as pool:
            names=list(PROFILES)
            for concurrency in [1,2]:
                for iteration in range(5):
                    order=names[iteration%len(names):]+names[:iteration%len(names)]
                    for profile in order:
                        start=time.perf_counter_ns()
                        pending=[pool.submit(execute,query,profile,report['rows']) for _ in range(concurrency)]
                        results=[task.result() for task in pending]
                        record['samples'].append({'profile':profile,'concurrency':concurrency,
                            'iteration':iteration,'warmup':iteration<2,'wall_ns':time.perf_counter_ns()-start,'results':results})
                        save()
        ids=[r['query_id'] for s in record['samples'] for r in s['results']]
        sql="SYSTEM FLUSH LOGS; SELECT query_id,type,query_duration_ms,read_rows,read_bytes,result_rows,memory_usage,ProfileEvents,Settings FROM system.query_log WHERE type IN ('QueryFinish','ExceptionWhileProcessing') AND query_id IN ("+','.join("'"+v+"'" for v in ids)+') FORMAT JSON'
        counters=json.loads(subprocess.run(['docker','exec','-i',container,'clickhouse-client','--multiquery'],input=sql,text=True,capture_output=True,check=True,timeout=30).stdout)
        if not set(ids)<={r['query_id'] for r in counters['data']}:
            raise ValueError('Missing diagnostic counters')
        (args.output/'counters.json').write_text(json.dumps(counters,indent=2)+'\n')
        record['complete']=True
    finally:
        save()


if __name__=='__main__':
    main()
