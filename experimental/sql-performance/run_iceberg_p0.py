#!/usr/bin/env python3
"""Owned P0 layout/staleness controls. No production writer/catalogue mutation."""
import argparse
import copy
import datetime
import hashlib
import json
from pathlib import Path
import time
import common
from harness import Query, EngineError, equivalent, measure, failure_details
from iceberg import Iceberg
from iceberg_runner import IcebergServices, RunnerClient, prepared_query
from iceberg_access import s3, upload, inspect_manifest, timestamp_metrics, require_access_counters
from iceberg_p0 import events, layout, can_prune_manifest, summary_null_flag, require_removed_table_refusal
from run_iceberg_runner import save
from source_evidence import snapshot as snapshot_sources


def write_file(path, rows):
    import pyarrow as pa
    import pyarrow.parquet as pq
    schema = pa.schema([pa.field(n,t,nullable=False) for n,t in
                        [('id',pa.string()),('ts',pa.timestamp('us',tz='UTC')),('tenant',pa.string()),
                         ('E',pa.string()),('wide',pa.string()),('payload',pa.string())]])
    values=[dict((k,v) for k,v in r.items() if k!='micros') | {'ts':r['micros']} for r in rows]
    pq.write_table(pa.Table.from_pylist(values,schema=schema),path,row_group_size=1024,
                   compression='zstd',use_dictionary=['tenant','E'],write_page_index=True)
    return {'bytes':path.stat().st_size,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}


def oracle(rows, tenant, start, end):
    result=[]
    for row in rows:
        if row['tenant']==tenant and start<=row['micros']<end and row['E']=='match':
            value=dict(row);value.pop('micros')
            value['ts']=(datetime.datetime(1970,1,1)+datetime.timedelta(microseconds=row['micros'])).strftime('%Y-%m-%d %H:%M:%S.%f')
            result.append(value)
    return sorted(result,key=lambda r:r['id'])


def inspect_summaries(client,metadata,start,end):
    snapshot=metadata['current-snapshot-id']
    location=next(s['manifest-list'] for s in metadata['snapshots'] if s['snapshot-id']==snapshot)
    # Exact Avro summary bytes, not decoded local-time strings.
    manifests=client.rows(f"SELECT manifest_path,partition_spec_id,content,arrayMap(x -> (x.contains_null,hex(x.lower_bound),hex(x.upper_bound)),partitions) FROM {s3(location,'Avro')}")[0]
    specs={p['spec-id']:p['fields'] for p in metadata['partition-specs']}
    schema=next(s for s in metadata['schemas'] if s['schema-id']==metadata['current-schema-id'])
    clock=next(f for f in schema['fields'] if f['name']=='ts')
    result=[]
    for path,spec_id,content,summaries in manifests:
        fields=specs.get(spec_id,[])
        known=(len(fields)==1 and len(summaries)==1 and fields[0]['source-id']==clock['id'] and clock['type'] in ('timestamp','timestamptz'))
        transform=fields[0]['transform'] if known else 'unsupported'
        width=8 if transform=='identity' else 4
        def decode(value):
            if value is None:return None
            data=bytes.fromhex(value)
            return int.from_bytes(data,'little',signed=True) if len(data)==width else None
        summary=dict(content=content,spec_matches=known,transform=transform,
                     contains_null=summary_null_flag(summaries[0][0]) if known else None,
                     lower=decode(summaries[0][1]) if known else None,
                     upper=decode(summaries[0][2]) if known else None)
        pruned=can_prune_manifest(summary,start,end)
        # Read the full manifest independently to prove any reference exclusion.
        entries=client.rows(f"SELECT status,data_file.file_path,data_file.record_count,arrayMap(x -> (x.1,hex(x.2)),data_file.lower_bounds),arrayMap(x -> (x.1,hex(x.2)),data_file.upper_bounds),data_file.null_value_counts FROM {s3(path,'Avro')}")[0]
        metrics=timestamp_metrics(schema,entries,start,end-1)
        if pruned and not all(m['bounds_exclude_window'] and m['zero_null_count'] for m in metrics):
            raise ValueError('Summary exclusion lacks independent file-bound confirmation')
        result.append(dict(path=path,summary=summary,reference_pruned=pruned,files=metrics))
    return {'scope':'Reference classification of real summaries; pinned engine still opens manifests. Not an installed reader optimization.',
            'metadata':metadata,'manifests':result,'total':len(result),'reference_selected':sum(not r['reference_pruned'] for r in result)}


def run(args):
    args.output.mkdir(parents=True,exist_ok=False);snapshot_sources(args.output)
    saved=json.loads(args.template.read_text())
    template=next(c for c in saved if c['name']=='selective')['queries'][0]
    if template['sql'].count('`exp_ice`.`logs.clickhouse`')!=1:
        raise ValueError('Expected one frozen fixture relation')
    rows=events(args.rows)
    report={'complete':False,'rows':args.rows,'template_sha256':hashlib.sha256(args.template.read_bytes()).hexdigest(),
            'scope':'Retained generated SQL on new explicitly pinned owned fixtures, complete payloads; not runner authorization or ingestion throughput',
            'layouts':{},'cases':{}}
    def execute(client,q):
        begin=time.perf_counter_ns();raw,qid=client.raw(q.sql+' FORMAT JSON',q.settings)
        value=json.loads(raw);elapsed=time.perf_counter_ns()-begin
        return sorted(value['data'],key=lambda r:r['id']),{'wall_ns':elapsed,'engine':dict(value['statistics'],query_id=qid)}
    def query(name,meta,tenant,start,end):
        q=copy.deepcopy(template)
        q['sql']=q['sql'].replace('`exp_ice`.`logs.clickhouse`','`exp_ice`.`logs.'+name+'`')
        q['settings']['iceberg_snapshot_id']=str(meta['current-snapshot-id'])
        q['parameters'].update(rsigma_tenant='a',rsigma_scan_from=start,rsigma_emit_from=start,rsigma_as_of=end-1)
        prepared=prepared_query(q,meta['current-snapshot-id'])
        return Query(prepared.sql,dict(prepared.settings,param_rsigma_tenant=tenant))
    try:
        with IcebergServices(args.output) as services:
            client=RunnerClient(services)
            with Iceberg(services,client,args.output) as ice:
                time_paths=[]
                for order in ('arrival','time','tenant','hour'):
                    began=time.perf_counter_ns();paths=[];files=[]
                    if order=='hour':
                        paths=time_paths
                    else:
                        for index,part in enumerate(layout(rows,order,4)):
                            file=args.output/(order+'-'+str(index)+'.parquet')
                            files.append(write_file(file,part))
                            path=f's3://warehouse/staging/{order}-{index}.parquet'
                            upload(ice,file,path);file.unlink();paths.append(path)
                        if order=='time':time_paths=paths
                    ice.import_files(paths,order,partition='hour' if order=='hour' else None)
                    meta=ice.observe('namespaces/logs/tables/'+order)['metadata']
                    entries=inspect_manifest(client,meta)
                    schema=next(s for s in meta['schemas'] if s['schema-id']==meta['current-schema-id'])
                    report['layouts'][order]={'metadata':meta,'entries':entries,'files':files,
                        'timestamp_metrics':timestamp_metrics(schema,entries,-4096000000,-3968000001),
                        'preparation_ns':time.perf_counter_ns()-began}
                for name,tenant,start,end in [('negative','a',-4096000000,-3968000000),('rare-tenant','b',0,128000000),('broad','a',-args.rows//2*1000000,args.rows//2*1000000)]:
                    queries={order:query(order,r['metadata'],tenant,start,end) for order,r in report['layouts'].items()}
                    report['cases'][name]=measure(lambda q:execute(client,q),queries,oracle(rows,tenant,start,end),warmups=1,repeats=3)
                    save(args.output/'report.json',report)
                base=query('time',report['layouts']['time']['metadata'],'a',0,128000000)
                variants={'fresh':base,'stale-5s':Query(base.sql,dict(base.settings,iceberg_metadata_staleness_ms='5000'))}
                report['staleness']=measure(lambda q:execute(client,q),variants,oracle(rows,'a',0,128000000),warmups=1,repeats=3)
                # Pin new metadata while a long-lived old cache entry still exists.
                old=Query(base.sql,dict(base.settings,iceberg_metadata_staleness_ms='60000'))
                equivalent(execute(client,old)[0],oracle(rows,'a',0,128000000))
                late=dict(rows[1],id='late-new',micros=1000000,tenant='a',E='match')
                file=args.output/'late.parquet';write_file(file,[late]);path='s3://warehouse/staging/late.parquet'
                upload(ice,file,path);file.unlink();ice.import_files([path],'time')
                new_meta=ice.observe('namespaces/logs/tables/time')['metadata']
                new=query('time',new_meta,'a',0,128000000)
                report['snapshot_controls']=[]
                for name,q,expected in [('old-stale',old,oracle(rows,'a',0,128000000)),('new-stale',Query(new.sql,dict(new.settings,iceberg_metadata_staleness_ms='60000')),oracle(rows+[late],'a',0,128000000)),('new-fresh',new,oracle(rows+[late],'a',0,128000000)),('old-again',base,oracle(rows,'a',0,128000000))]:
                    try:
                        actual,timing=execute(client,q);equivalent(actual,expected)
                        report['snapshot_controls'].append({'case':name,'status':'correct','rows':len(actual),**timing})
                    except EngineError as error:
                        if name!='new-stale':raise
                        report['snapshot_controls'].append({'case':name,'status':'refused','error':str(error)})
                report['plans']={order:client.plans(query(order,r['metadata'],'a',-4096000000,-3968000000)) for order,r in report['layouts'].items()}
                # Several immutable commits produce separate time-local manifests.
                for path in time_paths:
                    ice.import_files([path],'manifests',partition='hour')
                meta=ice.observe('namespaces/logs/tables/manifests')['metadata']
                report['manifest_control']=inspect_summaries(client,meta,-4096000000,-3968000000)
                control=query('manifests',meta,'a',-4096000000,-3968000000)
                actual,timing=execute(client,control)
                equivalent(actual,oracle(rows,'a',-4096000000,-3968000000))
                report['manifest_control']['complete_query']=timing
                # Dropping an owned catalogue entry must not be mistaken for
                # authority to keep reading cached metadata. Never purge shared files.
                equivalent(execute(client,old)[0],oracle(rows,'a',0,128000000))
                dropped=services.session.delete('http://'+ice.address(ice.catalog)+':5000/v1/namespaces/logs/tables/time',
                    headers={'Authorization':'Bearer rsigma-fixture-token'},timeout=5)
                dropped.raise_for_status()
                report['removed_table_controls']=[]
                for label,q in [('cached',old),('fresh',base)]:
                    refusal=require_removed_table_refusal(lambda: execute(client,q),'exp_ice.logs.time')
                    report['removed_table_controls'].append({'case':label,**refusal})
                report['counters']=client.counters()
                ids=[s['engine']['query_id'] for case in report['cases'].values() for samples in case['samples'].values() for s in samples]
                ids += [s['engine']['query_id'] for samples in report['staleness']['samples'].values() for s in samples]
                require_access_counters(report['counters'],ids)
        report['complete']=True
    except BaseException as error:
        report['failure']={'type':type(error).__name__,'details':failure_details(error)};raise
    finally:save(args.output/'report.json',report)


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);p.add_argument('--template',type=Path,required=True)
    p.add_argument('--rows',type=int,choices=(16384,65536),default=16384)
    run(p.parse_args())
