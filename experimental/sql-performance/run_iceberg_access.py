#!/usr/bin/env python3
"""Owned Iceberg metrics/layout/reader audit; no production layout mutation."""
import argparse
import datetime
import hashlib
import json
from pathlib import Path
import time
import common
from iceberg_runner import IcebergServices, RunnerClient, BASE_MICROS, DETECTION, prepared_query
from iceberg import Iceberg
from iceberg_access import s3, inspect_manifest, timestamp_metrics, upload, require_access_counters
from run_iceberg_runner import export, save
from harness import Query, measure, failure_details
from conversion import error_record
from source_evidence import snapshot as snapshot_sources


def expected_rows(ids):
    base = datetime.datetime(2023, 11, 14, 22, 13, 20)
    result = []
    for i in ids:
        wide = hashlib.md5(str(i).encode(), usedforsecurity=False).hexdigest().upper()
        result.append({'id': str(i), 'ts': (base+datetime.timedelta(seconds=i)).strftime('%Y-%m-%d %H:%M:%S.%f'),
                       'tenant': 'a', 'E': 'match' if i%64 == 0 else 'other', 'wide': wide, 'payload': wide*8})
    return sorted(result, key=lambda r:r['id'])


def write_arrow(path, ids):
    import pyarrow as pa
    import pyarrow.parquet as pq
    rows = expected_rows(ids)
    for row in rows:
        row['ts'] = BASE_MICROS+int(row['id'])*1_000_000
    # Preserve the requested physical ordering; expected_rows sorts lexical IDs.
    rows.sort(key=lambda row:int(row['id']))
    schema = pa.schema([pa.field(n,t,nullable=False) for n,t in
                        [('id',pa.string()),('ts',pa.timestamp('us',tz='UTC')),('tenant',pa.string()),
                         ('E',pa.string()),('wide',pa.string()),('payload',pa.string())]])
    pq.write_table(pa.Table.from_pylist(rows,schema=schema),path,row_group_size=8192,
                   data_page_size=8192,write_batch_size=64,write_page_index=True,
                   use_dictionary=['tenant','E'],compression='zstd')
    meta=pq.read_metadata(path)
    return {'row_groups':meta.num_row_groups,'bytes':path.stat().st_size,
            'timestamp_null_counts':[meta.row_group(i).column(1).statistics.null_count for i in range(meta.num_row_groups)],
            'timestamp_page_indexes':[meta.row_group(i).column(1).has_column_index for i in range(meta.num_row_groups)]}


def run(args):
    args.output.mkdir(parents=True,exist_ok=False); snapshot_sources(args.output)
    report={'complete':False,'rows':args.rows,'profiles':{},'scope':'Experimental physical layouts and actual generated detection queries, full payloads, local S3; no production layout installation'}
    def execute(client,query):
        began=time.perf_counter_ns();raw,qid=client.raw(query.sql+' FORMAT JSON',query.settings)
        value=json.loads(raw);elapsed=time.perf_counter_ns()-began
        return sorted(value['data'],key=lambda r:r['id']),{'wall_ns':elapsed,'engine':dict(value['statistics'],query_id=qid)}
    try:
        with IcebergServices(args.output) as services:
            client=RunnerClient(services)
            with Iceberg(services,client,args.output) as ice:
                query_sets={};base_paths=[]
                for profile in ('clickhouse','sorted','interleaved','day'):
                    directory=args.output/profile;directory.mkdir()
                    record={'preparation_started_ns':time.perf_counter_ns()};report['profiles'][profile]=record
                    paths=[];footers=[]
                    if profile=='day':
                        paths=base_paths
                    else:
                        for part in range(4):
                            object_path=f's3://warehouse/staging/{profile}-{part}.parquet';paths.append(object_path)
                            if profile=='clickhouse':
                                client.raw(f"INSERT INTO FUNCTION {s3(object_path,'Parquet')} SELECT toString(number) id,fromUnixTimestamp64Micro(toInt64(number)*1000000+{BASE_MICROS}) ts,'a' tenant,if(number%64=0,'match','other') E,hex(MD5(toString(number))) wide,repeat(hex(MD5(toString(number))),8) payload FROM numbers({part*args.rows//4},{args.rows//4}) SETTINGS output_format_parquet_row_group_size=8192,output_format_parquet_data_page_size=8192")
                                footers.append(client.rows(f'SELECT * FROM {s3(object_path,"ParquetMetadata")}')[0])
                            else:
                                ids=range(part,args.rows,4) if profile=='interleaved' else range(part*args.rows//4,(part+1)*args.rows//4)
                                path=directory/f'{part}.parquet';footers.append(write_arrow(path,ids));upload(ice,path,object_path)
                                path.unlink()  # Remote fixture remains owned; retain footer evidence only.
                        if profile=='sorted':base_paths=paths
                    ice.import_files(paths,profile,partition='day' if profile=='day' else None)
                    metadata=ice.observe('namespaces/logs/tables/'+profile)['metadata'];snapshot=metadata['current-snapshot-id']
                    record.update(metadata=metadata,footers=footers,entries=inspect_manifest(client,metadata))
                    schema=next(s for s in metadata['schemas'] if s['schema-id']==metadata['current-schema-id'])
                    record['timestamp_metrics']=timestamp_metrics(schema,record['entries'],BASE_MICROS,BASE_MICROS+512_000_000-1)
                    record['preparation_ns']=time.perf_counter_ns()-record.pop('preparation_started_ns')
                    table='exp_ice.`logs.'+profile+'`';settings={'iceberg_snapshot_id':str(snapshot)}
                    columns=[row[:2] for row in client.rows('DESCRIBE TABLE '+table,settings)[0]]
                    cases=[{'name':name,'yaml':DETECTION,'from':BASE_MICROS+lo*1_000_000,'to':BASE_MICROS+hi*1_000_000,'history':0}
                           for name,lo,hi in [('selective',0,512),('empty',args.rows,args.rows+512),('broad',0,min(args.rows,65536))]]
                    save(directory/'fixture.json',{'database':'exp_ice','table':'logs.'+profile,'table_uuid':metadata['table-uuid'],'snapshot_id':snapshot,'columns':columns,'cases':cases})
                    exported=export(args.exporter,directory/'fixture.json',directory/'queries.json')
                    query_sets[profile]={name:prepared_query(queries[0],snapshot) for name,queries in exported.items()}
                    save(args.output/'report.json',report)
                report['cases']={}
                for name,ids in [('selective',range(0,512,64)),('empty',[]),('broad',range(0,min(args.rows,65536),64))]:
                    variants={p:q[name] for p,q in query_sets.items()}
                    report['cases'][name]=measure(lambda q:execute(client,q),variants,expected_rows(ids),warmups=2,repeats=args.samples)
                    print(name,{p:round(s['median_ns']/1e6,2) for p,s in report['cases'][name]['summaries'].items()},flush=True)
                    save(args.output/'report.json',report)
                report['reader_controls']={}
                for profile in ('clickhouse','sorted'):
                    q=query_sets[profile]['selective'];variants={'default':q}
                    for label,settings in [('partition-off',{'use_iceberg_partition_pruning':'0'}),('pages-off',{'input_format_parquet_page_filter_push_down':'0'}),('bloom-off',{'input_format_parquet_bloom_filter_push_down':'0'}),('small-footer',{'input_format_parquet_footer_read_size':'65536'}),('small-buffer',{'max_read_buffer_size_remote_fs':'65536'}),('short-seeks',{'remote_read_min_bytes_for_seek':'65536'}),('small-buffer-seeks',{'max_read_buffer_size_remote_fs':'65536','remote_read_min_bytes_for_seek':'65536'}),('prefetch-off',{'remote_filesystem_read_prefetch':'0'})]:
                        variants[label]=Query(q.sql,dict(q.settings,**settings))
                    report['reader_controls'][profile]=measure(lambda q:execute(client,q),variants,expected_rows(range(0,512,64)),warmups=2,repeats=args.samples)
                    print('reader',profile,{p:round(s['median_ns']/1e6,2) for p,s in report['reader_controls'][profile]['summaries'].items()},flush=True)
                report['broad_reader_controls']={}
                for profile in ('clickhouse','sorted'):
                    q=query_sets[profile]['broad']
                    variants={'default':q,'small-buffer-seeks':Query(q.sql,dict(q.settings,max_read_buffer_size_remote_fs='65536',remote_read_min_bytes_for_seek='65536'))}
                    report['broad_reader_controls'][profile]=measure(lambda q:execute(client,q),variants,expected_rows(range(0,min(args.rows,65536),64)),warmups=2,repeats=args.samples)
                report['point_controls']={}
                target=12345
                point_yaml=DETECTION.replace('E: match','wide: '+expected_rows([target])[0]['wide'])
                for profile in ('clickhouse','sorted'):
                    record=report['profiles'][profile];meta=record['metadata'];snapshot=meta['current-snapshot-id']
                    directory=args.output/profile
                    fixture=json.loads((directory/'fixture.json').read_text())
                    fixture['cases']=[{'name':'point','yaml':point_yaml,'from':BASE_MICROS,'to':BASE_MICROS+min(args.rows,65536)*1_000_000,'history':0}]
                    save(directory/'point-fixture.json',fixture)
                    point=export(args.exporter,directory/'point-fixture.json',directory/'point-queries.json')['point'][0]
                    generated=prepared_query(point,snapshot)
                    witness=Query("SELECT * FROM exp_ice.`logs."+profile+"` WHERE tenant='a' AND ts>=fromUnixTimestamp64Micro(toInt64("+str(BASE_MICROS)+")) AND ts<fromUnixTimestamp64Micro(toInt64("+str(BASE_MICROS+min(args.rows,65536)*1_000_000)+")) AND wide='"+expected_rows([target])[0]['wide']+"'",generated.settings)
                    variants={'generated':generated,'native-witness':witness,
                              'native-bloom-off':Query(witness.sql,dict(witness.settings,input_format_parquet_bloom_filter_push_down='0'))}
                    report['point_controls'][profile]=measure(lambda q:execute(client,q),variants,expected_rows([target]),warmups=2,repeats=args.samples)
                    print('point',profile,{p:round(s['median_ns']/1e6,2) for p,s in report['point_controls'][profile]['summaries'].items()},flush=True)
                    report['point_controls'][profile]['scope']='Native witness omits the canonical duplicate guard; fixture diagnostics only, not a production replacement'
                report['plans']={p:client.plans(q['selective']) for p,q in query_sets.items()}
                report['counters']=client.counters()
                ids=[sample['engine']['query_id'] for section in ('cases','reader_controls','broad_reader_controls','point_controls') for case in report[section].values() for samples in case['samples'].values() for sample in samples]
                require_access_counters(report['counters'],ids)
                report['settings']=client.rows("SELECT name,value FROM system.settings WHERE name LIKE '%iceberg%' OR name LIKE '%parquet%' OR name IN ('max_read_buffer_size','max_read_buffer_size_remote_fs','remote_read_min_bytes_for_seek','remote_filesystem_read_prefetch') ORDER BY name")[0]
                save(args.output/'report.json',report)
        report['complete']=True
    except BaseException as error:
        report['failure']={'causes':error_record(error),'details':failure_details(error)};raise
    finally:save(args.output/'report.json',report)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--exporter',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--rows',type=int,choices=(65536,262144),default=262144)
    parser.add_argument('--samples',type=int,choices=range(3,8),default=5)
    run(parser.parse_args())
