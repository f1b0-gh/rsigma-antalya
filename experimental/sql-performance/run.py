#!/usr/bin/env python3
"""Run explicitly selected experimental variants on owned pinned services."""
import argparse
from source_evidence import snapshot
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import platform
import time
from common import ROOT, convert, count_query, identity_query, correlated, expected
from catalogue import catalogue
from harness import Client, Query, equivalent, classify, measure, digest, failure_details
from services import Services
from storage import ingest
from conversion import error_record
from datasets import enrich, preflight
import logical


def save(path, value):
    path.write_text(json.dumps(value,indent=2,sort_keys=True)+'\n')


def all_experiments(binary, size, selected):
    result=logical.experiments(binary,size) if any(x<=10 for x in selected) else []
    if any(11<=x<=24 for x in selected):
        import physical
        result+=physical.experiments(binary,size)
    if any(25<=x<=33 for x in selected):
        import correlations
        result+=correlations.experiments(binary,size)
    if any(34<=x<=39 for x in selected):
        import execution_profiles
        result+=execution_profiles.experiments(binary,size)
    result=[e for e in result if e.id in selected]
    if {e.id for e in result} != selected:
        raise ValueError('Unimplemented selection: '+str(selected-{e.id for e in result}))
    return result


def run(args):
    args.output.mkdir(parents=True,exist_ok=False)
    snapshot(args.output)
    selected=set(map(int,args.ids.split(',')))
    if not selected or not selected <= set(range(1,39)):
        raise ValueError('Select IDs 1..38; compilation/Iceberg/hybrid have their own entry points')
    sizes=list(map(int,args.sizes.split(',')))
    if not sizes or any(n<8 or n>1_000_000 for n in sizes):
        raise ValueError('Sizes must be within 8..1000000')
    meta={'storage_profile':'hot_mergetree','deployment':'single local query server; no Iceberg or swarm',
          'base_commit':'d1713cb30376c2a5779d86068338e354ff120ccf',
          'rust_binary_sha256':hashlib.sha256(args.rust.read_bytes()).hexdigest(),
          'python':platform.python_version(),'load':os.getloadavg(),
          'sources':{str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest()
                     for p in Path(__file__).parent.glob('*.py')},'catalogue':catalogue(),
          'settings':'Fixed two-CPU/1536MiB services; two threads/1GiB/60s queries; caches off unless explicitly varied'}
    save(args.output/'metadata.json',meta)
    report={'complete':False,'sessions':[]}
    try:
        for session in range(args.sessions):
            out=args.output/('session-'+str(session));out.mkdir()
            record={'session':session,'load':os.getloadavg(),'scales':[]}
            report['sessions'].append(record)
            with Services(out) as services:
                client=Client(services)
                admitted={}
                for size in [8]+[n for n in sizes if n!=8]:
                    start=time.perf_counter_ns();storage=ingest(services,size)
                    scale={'rows':size,'ingest_ns':time.perf_counter_ns()-start,'storage':storage,'experiments':[]}
                    scale['enrichment']=enrich(client)
                    scale['schema']=preflight(client)
                    record['scales'].append(scale)
                    for experiment in all_experiments(args.rust,size,selected):
                        item={'id':experiment.id,'title':experiment.title,'scope':experiment.scope,
                              'baseline_kind':experiment.baseline_kind,'qualification':{},'preparation':[]}
                        scale['experiments'].append(item)
                        variants=dict(experiment.variants)
                        admission=dict(experiment.admission)
                        if experiment.case is not None:
                            try:
                                compiled=convert(experiment.case,'pysigma_ch',args.rust,0,1)
                                variants['pysigma_ch']=count_query(compiled) if experiment.case.kind=='detection' else correlated(compiled,experiment.case.kind)
                                if experiment.case.kind=='detection':
                                    admission['pysigma_ch']=identity_query(compiled)
                            except Exception as error:
                                item['qualification']['pysigma_ch']={'status':'conversion_error','causes':error_record(error)}
                        try:
                            for sql in experiment.preparation or []:
                                start=time.perf_counter_ns();client.raw(sql)
                                item['preparation'].append({'sql':sql,'wall_ns':time.perf_counter_ns()-start})
                        except Exception as error:
                            item.update(status='preparation_error',causes=error_record(error))
                            save(args.output/'report.json',report)
                            print(session,size,experiment.id,'preparation_error',str(error)[:180],flush=True)
                            continue
                        eligible={}
                        for name,query in variants.items():
                            try:
                                if size==8:
                                    control=admission.get(name,query)
                                    oracle=([[i] for i in experiment.case.ids] if name=='pysigma_ch' and experiment.case.kind=='detection' else experiment.identities) if name in admission else experiment.oracle
                                    actual,_=client.execute(control);equivalent(actual,oracle)
                                    admitted[experiment.id,name]=True
                                elif not admitted.get((experiment.id,name)):
                                    item['qualification'][name]={'status':'not_admitted_on_controls'}
                                    continue
                                actual,first=client.execute(query);equivalent(actual,experiment.oracle)
                                eligible[name]=query
                                item['qualification'][name]={'status':'equivalent','actual_sha256':digest(actual),'first_execution':first}
                            except Exception as error:
                                item['qualification'][name]={'status':classify(error),'causes':error_record(error)}
                                if hasattr(error,'actual'):
                                    item['qualification'][name].update(actual=error.actual,expected=error.expected)
                        item['storage']=client.rows("SELECT name,total_rows,total_bytes FROM system.tables WHERE database=currentDatabase() AND (startsWith(name,'exp_') OR name='events') ORDER BY name")[0]
                        item['queries']={k:asdict(v) for k,v in variants.items()}
                        item['plans']={k:client.plans(v) for k,v in eligible.items()}
                        if size!=8 and eligible:
                            try:
                                item['measurement']=measure(client.execute,eligible,experiment.oracle,args.warmups,args.repeats)
                                item['status']='measured'
                            except Exception as error:
                                item.update(status=classify(error),causes=error_record(error),failure=failure_details(error))
                        else:
                            item['status']='qualified' if eligible else 'rejected'
                        save(args.output/'report.json',report)
                        print(session,size,experiment.id,item['status'],
                              {k:round(v['median_ns']/1e6,2) for k,v in item.get('measurement',{}).get('summaries',{}).items()},flush=True)
                save(out/'query-counters.json',client.counters())
        report['complete']=True
    except Exception as error:
        report['failure']={'status':classify(error),'causes':error_record(error),'details':failure_details(error)}
        raise
    finally:
        save(args.output/'report.json',report)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--rust',type=Path,required=True)
    parser.add_argument('--ids',default=','.join(map(str,range(1,11))))
    parser.add_argument('--sizes',default='10000,100000,1000000')
    parser.add_argument('--sessions',type=int,choices=[1,2],default=2)
    parser.add_argument('--warmups',type=int,default=2)
    parser.add_argument('--repeats',type=int,default=7)
    run(parser.parse_args())


if __name__=='__main__':
    main()
