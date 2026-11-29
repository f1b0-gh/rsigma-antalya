#!/usr/bin/env python3
"""Full-output payload/shared-scan and pooled HTTP diagnostics on owned fixtures."""
import argparse
import json
from pathlib import Path
import time
from types import SimpleNamespace
from dataclasses import asdict
import requests
import common
from iceberg import Iceberg
from iceberg_runner import (IcebergServices, RunnerClient, BASE_MICROS, DETECTION,
                            DETECTION_ID, prepared_query, identity_refusal)
from iceberg_access import upload, shared_detections, require_pipeline_counters
from run_iceberg_access import write_arrow, expected_rows
from run_iceberg_runner import save, export
from harness import Query, measure, EngineError, failure_details
from conversion import error_record
from source_evidence import snapshot as snapshot_sources

SECOND_ID='33333333-3333-4333-8333-333333333333'


def measure_routes(execute, names, expected, samples):
    # Query.sql holds a local route label here; actual SQL is retained per tier.
    return measure(lambda route:execute(route.sql), {name:Query(name) for name in names},
                   expected, warmups=2, repeats=samples)


def run(args):
    args.output.mkdir(parents=True,exist_ok=False);snapshot_sources(args.output)
    report={'complete':False,'scope':'Fixture-only full-output diagnostics; candidate-first shortcut must fail the conflicting-identity promotion gate; HTTP pooling uses Python requests, not the production Arrow transport'}
    try:
        with IcebergServices(args.output) as services:
            client=RunnerClient(services)
            with Iceberg(services,client,args.output) as ice:
                path=args.output/'events.parquet';report['footer']=write_arrow(path,range(65536))
                object_path='s3://warehouse/staging/pipeline.parquet';upload(ice,path,object_path);path.unlink()
                ice.import_files([object_path],'pipeline')
                metadata=ice.observe('namespaces/logs/tables/pipeline')['metadata'];snapshot=metadata['current-snapshot-id']
                cold='`exp_ice`.`logs.pipeline`';hot='`default`.`pipeline_hot`';settings={'iceberg_snapshot_id':str(snapshot)}
                client.raw(f'CREATE TABLE {hot} ENGINE=MergeTree ORDER BY (tenant,ts,id) AS SELECT * FROM {cold}',settings)
                columns=[row[:2] for row in client.rows('DESCRIBE TABLE '+cold,settings)[0]]
                yaml=DETECTION+'---\n'+DETECTION.replace(DETECTION_ID,SECOND_ID).replace('title: source','title: other').replace('name: source','name: other').replace('E: match','E: other')
                fixture={'database':'exp_ice','table':'logs.pipeline','table_uuid':metadata['table-uuid'],'snapshot_id':snapshot,'columns':columns,
                         'cases':[{'name':'window','yaml':yaml,'from':BASE_MICROS,'to':BASE_MICROS+8192_000_000,'history':0}]}
                save(args.output/'fixture.json',fixture)
                exported=export(args.exporter,args.output/'fixture.json',args.output/'queries.json')['window']
                cold_queries=[(q['rule_id'],prepared_query(q,snapshot)) for q in exported]
                # Hot is an owned identical fixture witness, not a restored source manifest.
                hot_queries=[]
                for rule,q in cold_queries:
                    if q.sql.count(cold)!=1:raise ValueError('Unexpected physical source references')
                    hot_queries.append((rule,Query(q.sql.replace(cold,hot),{k:v for k,v in q.settings.items() if k!='iceberg_snapshot_id'})))
                expected=expected_rows(range(0,8192,64));all_rows=expected_rows(range(8192))
                batch_expected=sorted([dict(row,rule_id=DETECTION_ID if row['E']=='match' else SECOND_ID) for row in all_rows],key=lambda r:(r['rule_id'],r['id']))
                report['tiers']={}
                def fetch(q,used=client):
                    raw,qid=used.raw(q.sql+' FORMAT JSON',q.settings)
                    return json.loads(raw)['data'],qid
                for tier,queries,table in [('cold',cold_queries,cold),('hot',hot_queries,hot)]:
                    record={};report['tiers'][tier]=record
                    query=next(q for rid,q in queries if rid==DETECTION_ID)
                    raw_bounds=f"tenant='a' AND ts>=fromUnixTimestamp64Micro(toInt64({BASE_MICROS})) AND ts<fromUnixTimestamp64Micro(toInt64({BASE_MICROS+8192_000_000}))"
                    safe_candidates=Query('SELECT id FROM ('+query.sql+')',query.settings)
                    unsafe_candidates=Query(f"SELECT id FROM {table} WHERE {raw_bounds} AND E='match'",query.settings)
                    def staged(candidate):
                        rows,first=fetch(candidate);ids=[row['id'] for row in rows]
                        if any(not value.isascii() or not value.isdigit() for value in ids):raise ValueError('Unexpected candidate ID')
                        if not ids:return [],[first]
                        lookup=Query(f"SELECT DISTINCT * FROM {table} WHERE {raw_bounds} AND id IN ("+','.join("'"+i+"'" for i in ids)+')',query.settings)
                        result,second=fetch(lookup);return result,[first,second]
                    def payload(route):
                        start=time.perf_counter_ns()
                        if route=='full':rows,qid=fetch(query);ids=[qid]
                        else:rows,ids=staged(safe_candidates if route=='validated-two-stage' else unsafe_candidates)
                        elapsed=time.perf_counter_ns()-start
                        return sorted(rows,key=lambda r:r['id']),{'wall_ns':elapsed,'query_ids':ids}
                    record['payload']=measure_routes(payload,['full','validated-two-stage','candidate-first'],expected,args.samples)
                    shared=shared_detections(queries)
                    record['sql']={'prepared':[{'rule_id':rid,**asdict(q)} for rid,q in queries], 'shared':asdict(shared), 'safe_candidates':asdict(safe_candidates), 'unsafe_candidates':asdict(unsafe_candidates),'lookup_source':table,'lookup_bounds':raw_bounds}
                    def batch(route):
                        start=time.perf_counter_ns();rows=[];ids=[]
                        if route=='shared':rows,qid=fetch(shared);ids.append(qid)
                        else:
                            for rule,q in queries:
                                values,qid=fetch(q);ids.append(qid);rows.extend(dict(row,rule_id=rule) for row in values)
                        elapsed=time.perf_counter_ns()-start
                        return sorted(rows,key=lambda r:(r['rule_id'],r['id'])),{'wall_ns':elapsed,'query_ids':ids}
                    record['batch']=measure_routes(batch,['separate','shared'],batch_expected,args.samples)
                    def transport(route):
                        start=time.perf_counter_ns()
                        if route=='reused':rows,qid=fetch(query)
                        else:
                            with requests.Session() as session:
                                session.trust_env=False
                                rows,qid=fetch(query,RunnerClient(SimpleNamespace(session=session,ch=services.ch)))
                        elapsed=time.perf_counter_ns()-start
                        return sorted(rows,key=lambda r:r['id']),{'wall_ns':elapsed,'query_ids':[qid]}
                    record['pooling']=measure_routes(transport,['reused','fresh'],expected,args.samples)
                    print(tier,{kind:{route:round(s['median_ns']/1e6,2) for route,s in record[kind]['summaries'].items()} for kind in ('payload','batch','pooling')},flush=True)
                    save(args.output/'report.json',report)
                    if tier=='hot':
                        client.raw(f"INSERT INTO {hot} SELECT id,ts,tenant,'hidden-conflict' E,wide,payload FROM {cold} WHERE id='1'",settings)
                        record['conflict_controls']={}
                        for route,execute in [('full',lambda:fetch(query)),('validated-two-stage',lambda:staged(safe_candidates)),('candidate-first',lambda:staged(unsafe_candidates)),('shared',lambda:fetch(shared))]:
                            try:execute()
                            except EngineError as error:
                                if not identity_refusal(error):raise
                                record['conflict_controls'][route]='refused'
                            else:record['conflict_controls'][route]='accepted'
                        if record['conflict_controls']!={'full':'refused','validated-two-stage':'refused','candidate-first':'accepted','shared':'refused'}:
                            raise ValueError('Unexpected duplicate-integrity diagnostic')
                report['candidate_first_promotion']='rejected: hides contradictory nonmatching duplicate'
                report['counters']=client.counters()
                # Deliberate error queries are not QueryFinish entries.
                measured={tier:[qid for kind in ('payload','batch','pooling') for samples in record[kind]['samples'].values() for sample in samples for qid in sample['query_ids']]
                          for tier,record in report['tiers'].items()}
                require_pipeline_counters(report['counters'],measured)
                report['snapshot']=snapshot
        report['complete']=True
    except BaseException as error:
        report['failure']={'causes':error_record(error),'details':failure_details(error)};raise
    finally:save(args.output/'report.json',report)


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--exporter',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True);parser.add_argument('--samples',type=int,choices=range(3,8),default=5)
    run(parser.parse_args())
