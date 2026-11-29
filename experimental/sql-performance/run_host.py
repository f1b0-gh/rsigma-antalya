#!/usr/bin/env python3
"""Experimental compile caching and full SQL/transfer/Rust execution probes."""
import argparse
from source_evidence import snapshot
import hashlib
import json
from pathlib import Path
import subprocess
import time
from common import CASES_BY_NAME, CASES, convert, count_query, identity_query, expected
from harness import Client, Query, measure, equivalent, decode_count_tsv, digest
from cache import CompilationCache
from services import Services
from storage import ingest
from datasets import preflight
from references import references
from run import save
from harness import failure_details, classify
from conversion import error_record


def run(args):
    args.output.mkdir(parents=True,exist_ok=False)
    snapshot(args.output)
    report={'complete':False,'sessions':[],'query_storage_profile':'hot_mergetree','deployment':'single local query server plus host Rust subprocess; no Iceberg or swarm','scope':'39 immutable process-local compile cache; 42 scalar Int64 residual predicate with complete HTTP transfer and Rust subprocess cost'}
    save(args.output/'metadata.json',{'converter_sha256':hashlib.sha256(args.rust.read_bytes()).hexdigest(),'hybrid_sha256':hashlib.sha256(args.hybrid.read_bytes()).hexdigest(),'sources':{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in Path(__file__).parent.iterdir() if p.suffix in ('.py','.rs')}})
    try:
        for session in range(args.sessions):
            out=args.output/str(session);out.mkdir();record={'session':session,'scales':[]};report['sessions'].append(record)
            with Services(out) as services:
                client=Client(services);admitted=set()
                if session==0:
                    from integer_boundaries import verify
                    save(out/'boundaries.json',verify(client,args.rust))
                case=CASES_BY_NAME['numeric'];cache=CompilationCache()
                request={'rule':case.rule(),'binary_sha256':hashlib.sha256(args.rust.read_bytes()).hexdigest(),
                         'options':{'table':'events','event_id_field':'id','timestamp_field':'@timestamp','array_fields':'Tags','as_of_unix_micros':str(case.as_of_micros)},
                         'format':'default','numeric_schema':None,'optimized':True}
                def compile(_):
                    result=convert(case,'rsigma_ch',args.rust,0,1)
                    return {k:v for k,v in result.items() if k!='samples_ns'}
                first_start=time.perf_counter_ns();oracle=cache.get(request,compile);cold=time.perf_counter_ns()-first_start
                def compile_execute(query):
                    start=time.perf_counter_ns()
                    actual=compile(request) if query.sql=='uncached' else cache.get(request,compile)
                    return actual,{'wall_ns':time.perf_counter_ns()-start}
                record['compilation']={'id':39,'cold_cache_fill_ns':cold,'request':request,
                    'measurement':measure(compile_execute,{'before':Query('uncached'),'after':Query('cached')},oracle)}
                for size in [8,10000,100000,1000000]:
                    storage=ingest(services,size);preflight(client)
                    compiled=convert(case,'rsigma_ch',args.rust,0,1)
                    query='SELECT id,Value FROM events WHERE Value>=0'
                    def hybrid(identities=False):
                        started=time.perf_counter_ns()
                        body,query_id=client.raw(query+(' ORDER BY id' if identities else '')+' FORMAT TabSeparated')
                        transferred=time.perf_counter_ns()
                        proc=subprocess.run([str(args.hybrid)]+(['--identities'] if identities else []),input=body,text=True,capture_output=True,timeout=60,check=True)
                        actual=[[int(v)] for v in proc.stdout.splitlines()] if identities else decode_count_tsv(proc.stdout)
                        return actual,{'wall_ns':time.perf_counter_ns()-started,'transfer_ns':transferred-started,'response_bytes':len(body.encode()),'query_id':query_id}
                    if size==8:
                        equivalent(hybrid(True)[0],[[i] for i in case.ids])
                        equivalent(client.execute(identity_query(compiled))[0],[[i] for i in case.ids])
                    def execute(q):return hybrid() if q.sql=='hybrid' else client.execute(q)
                    variants={'before':count_query(compiled),'native_sql':Query('SELECT count() FROM events WHERE Value>=4'),'after':Query('hybrid')}
                    item={'id':42,'rows':size,'storage':storage,'measurement':measure(execute,variants,[[expected(case,size)]],2,7),
                          'sql':query,'hybrid_resource_scope':'Rust subprocess runs on host; same end-to-end wall clock, additional host CPU/memory; no equal-quota engine claim'}
                    record['scales'].append(item)
                    item['references']=references(services,args.rust,CASES,size,admitted)
                    save(args.output/'report.json',report)
                    print(session,size,{k:round(v['median_ns']/1e6,2) for k,v in item['measurement']['summaries'].items()},flush=True)
                save(out/'query-counters.json',client.counters())
        report['complete']=True
    except Exception as error:
        report['failure']={'status':classify(error),'causes':error_record(error),'details':failure_details(error)}
        raise
    finally:save(args.output/'report.json',report)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);p.add_argument('--rust',type=Path,required=True);p.add_argument('--hybrid',type=Path,required=True);p.add_argument('--sessions',type=int,choices=[1,2],default=2)
    run(p.parse_args())
