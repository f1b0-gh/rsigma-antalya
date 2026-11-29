#!/usr/bin/env python3
"""Actual Iceberg file/row-group pruning and immutable hot/cold branch prototypes."""
import argparse
from source_evidence import snapshot as snapshot_sources
import hashlib
from pathlib import Path
import time
from common import ROOT
from contracts import identical_overlap
from services import Services
from harness import Client, Query, equivalent, measure, UnsupportedProfile
from iceberg import Iceberg, fixture
from run import save
from harness import failure_details, classify
from conversion import error_record


def run(args):
    args.output.mkdir(parents=True,exist_ok=False)
    snapshot_sources(args.output)
    report={'complete':False,'sessions':[],'query_storage_profiles':{'40':'iceberg_cold','41':'mergetree_hot_plus_iceberg_cold'},'deployment':'single local query server with local S3-compatible storage and REST catalogue; no swarm','images':{'s3':fixture.S3_IMAGE,'catalog':fixture.CATALOG_IMAGE,'importer':fixture.ICE_IMAGE},
            'scope':'Immutable four-file unpartitioned Iceberg snapshots; contiguous integer ids and identical overlap. No partition evolution, deletes, multi-snapshot or general Sigma claim.',
            'sources':{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in Path(__file__).parent.glob('*.py')}}
    try:
        for session in range(args.sessions):
            out=args.output/str(session);out.mkdir();record={'session':session,'scales':[]};report['sessions'].append(record)
            with Services(out) as services:
                client=Client(services)
                with Iceberg(services,client,out) as ice:
                    for size in [8,10000,100000,1000000]:
                        item={'rows':size,'preparation':[]};record['scales'].append(item)
                        table='events_'+str(size);paths=[]
                        for index in range(4):
                            start=size*index//4;end=size*(index+1)//4
                            path='warehouse/staging/'+table+'-'+str(index)+'.parquet';paths.append('s3://'+path)
                            sql=f"INSERT INTO FUNCTION s3('http://rustfs:9000/{path}','rsigmaprobe','rsigmaprobe-secret','Parquet') SELECT toInt64(number) AS id,toInt64(number%8) AS Value,repeat(toString(number%10),256) AS wide FROM numbers({start},{end-start}) SETTINGS output_format_parquet_row_group_size=8192"
                            began=time.perf_counter_ns();client.raw(sql);item['preparation'].append({'sql':sql,'wall_ns':time.perf_counter_ns()-began})
                        began=time.perf_counter_ns();ice.import_files(paths,table);item['import_ns']=time.perf_counter_ns()-began
                        metadata=ice.observe('namespaces/logs/tables/'+table);item['catalog']=metadata
                        snapshot=metadata['metadata']['current-snapshot-id']
                        settings={'iceberg_snapshot_id':str(snapshot),'optimize_trivial_count_query':'0','use_iceberg_metadata_files_cache':'0'}
                        cold='exp_ice.`logs.'+table+'`'
                        actual,_=client.rows(f'SELECT count(),uniqExact(id),min(id),max(id),sum(Value) FROM {cold}',settings)
                        equivalent(actual,[[size,size,0,size-1,sum(i%8 for i in range(size))]])
                        limit=max(1,size//100)
                        sql=f'SELECT count() FROM {cold} WHERE id<{limit}'
                        before=dict(settings,use_iceberg_partition_pruning='0',allow_experimental_iceberg_read_optimization='0',input_format_parquet_filter_push_down='0')
                        variants={'before':Query(sql,before),
                            'file_pruning':Query(sql,dict(before,allow_experimental_iceberg_read_optimization='1')),
                            'row_group_pruning':Query(sql,dict(before,input_format_parquet_filter_push_down='1'))}
                        item['pruning']={'id':40,'measurement':measure(client.execute,variants,[[limit]]),'plans':{k:client.plans(q) for k,q in variants.items()}}
                        hot_started=time.perf_counter_ns()
                        client.raw('DROP TABLE IF EXISTS exp_hot')
                        client.raw(f'CREATE TABLE exp_hot ENGINE=MergeTree ORDER BY id AS SELECT toInt64(number) AS id,toInt64(number%8) AS Value FROM numbers({size//2},{size-size//2})')
                        item['hot_preparation_ns']=time.perf_counter_ns()-hot_started
                        # Predicate pushdown is allowed only after proving source uniqueness and equal overlapping payloads.
                        conflict=client.rows(f'SELECT count() FROM exp_hot h INNER JOIN {cold} c ON h.id=c.id WHERE h.Value!=c.Value',settings)[0]
                        equivalent(conflict,[[0]])
                        hot_unique=client.rows('SELECT count(),uniqExact(id) FROM exp_hot')[0]
                        equivalent(hot_unique,[[size-size//2,size-size//2]])
                        def union(filtered):
                            suffix=' WHERE Value>=4' if filtered else ''
                            return f'SELECT id,Value,0 AS priority FROM exp_hot{suffix} UNION ALL SELECT id,Value,1 AS priority FROM {cold}{suffix}'
                        def query(filtered,identities=False):
                            cols='id' if identities else 'count()'
                            return Query(f'SELECT {cols} FROM (SELECT id,argMin(Value,priority) AS v FROM ({union(filtered)}) GROUP BY id) WHERE v>=4'+(' ORDER BY id' if identities else ''),settings)
                        if size==8:
                            identical_overlap(client.rows('SELECT id,Value FROM exp_hot')[0],client.rows(f'SELECT id,Value FROM {cold}',settings)[0])
                            for filtered in (False,True):equivalent(client.execute(query(filtered,True))[0],[[4],[5],[6],[7]])
                        variants={'before':query(False),'after':query(True)}
                        item['hot_cold']={'id':41,'measurement':measure(client.execute,variants,[[sum(i%8>=4 for i in range(size))]]),'plans':{k:client.plans(q) for k,q in variants.items()}}
                        item['storage']=client.rows("SELECT name,total_rows,total_bytes FROM system.tables WHERE name='exp_hot'")[0]
                        save(args.output/'report.json',report)
                        print(session,size, {name:{k:round(v['median_ns']/1e6,2) for k,v in item[name]['measurement']['summaries'].items()} for name in ('pruning','hot_cold')},flush=True)
                save(out/'query-counters.json',client.counters())
        report['complete']=True
    except Exception as error:
        report['failure']={'status':classify(error),'causes':error_record(error),'details':failure_details(error)}
        raise
    finally:save(args.output/'report.json',report)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);p.add_argument('--sessions',type=int,choices=[1,2],default=2)
    run(p.parse_args())
