#!/usr/bin/env python3
"""Actual Rust layout/read-pin qualification; complete logical rows and counters.

Timings include fresh REST GET, schema/physical check and SELECT HTTP calls;
exclude runner scheduling, authorization admission and completion receipts.
"""
import argparse
import json
import hashlib
import os
import subprocess
import time
from pathlib import Path
import common
from iceberg import Iceberg
from iceberg_runner import IcebergServices, RunnerClient
from iceberg_access import upload, s3
from iceberg_read_pin import require_counters, require_immutable_setting_refusal
from harness import equivalent, failure_details, EngineError
from run_iceberg_runner import save


def run(args):
    args.output.mkdir(parents=True,exist_ok=False)
    report={'complete':False,'scope':__doc__,'cases':[],'controls':{}}
    try:
        with IcebergServices(args.output) as services:
            client=RunnerClient(services)
            with Iceberg(services,client,args.output) as ice:
                paths={}
                for name,root in [('arrival',args.files/'arrival'),('clustered',args.files)]:
                    paths[name]=[]
                    for part in range(4):
                        path=f's3://warehouse/staging/{name}-{part}.parquet'
                        upload(ice,root/f'{part}.parquet',path);paths[name].append(path)
                    ice.import_files(paths[name],name)
                base='http://'+ice.address(ice.catalog)+':5000/v1/namespaces/logs/tables/'
                headers={'Authorization':'Bearer rsigma-fixture-token'}
                def observe(name):
                    reply=services.session.get(base+name,headers=headers,timeout=5)
                    reply.raise_for_status();return reply.json()
                docs={name:observe(name) for name in paths}
                doc=docs['clustered'];meta=doc['metadata']
                source=args.output/'catalogue.json';save(source,doc)
                exported=args.output/'pin.json'
                env=dict(os.environ,RSIGMA_PIN_INPUT=str(source.resolve()),RSIGMA_PIN_OUTPUT=str(exported.resolve()))
                started=time.perf_counter_ns()
                subprocess.run([str(args.exporter.resolve()),'--exact','export_read_pin_fixture','--ignored'],env=env,check=True,timeout=30,capture_output=True)
                pin=json.loads(exported.read_text())
                url='http://rustfs:9000/'+meta['location'].removeprefix('s3://')
                client.raw(f"CREATE NAMED COLLECTION fixture_ice AS url='{url}',access_key_id='rsigmaprobe',secret_access_key='rsigmaprobe-secret'")
                client.raw(pin['ddl'],{'iceberg_snapshot_id':str(meta['current-snapshot-id'])})
                report['read_pin_preparation_ns']=time.perf_counter_ns()-started
                report['pin']=pin
                schema=client.rows('DESCRIBE TABLE exp_ice.`logs.clustered`',{'iceberg_snapshot_id':str(meta['current-snapshot-id'])})[0]
                expected_schema=[r[:2] for r in schema]
                described_pin=client.rows('DESCRIBE TABLE default.pinned',{'iceberg_snapshot_id':str(meta['current-snapshot-id'])})[0]
                equivalent([r[:2] for r in described_pin],expected_schema)
                # system.columns uses compact type text; DESCRIBE is pretty-printed.
                # Establish both representations on the same verified physical table.
                # Never strip quoted whitespace or erase token boundaries.
                compact_schema=client.rows("SELECT name,type FROM system.columns WHERE database='default' AND table='pinned' ORDER BY position")[0]
                report['schema']={'catalogue_describe':expected_schema,'pinned_describe':[r[:2] for r in described_pin],'pinned_columns':compact_schema}
                def physical():
                    rows,stats=client.rows("SELECT toString(t.uuid),t.engine,t.engine_full,c.name,c.type FROM system.tables t INNER JOIN system.columns c ON t.database=c.database AND t.name=c.table WHERE t.database='default' AND t.name='pinned' ORDER BY c.position")
                    equivalent([r[3:] for r in rows],compact_schema)
                    for row in rows:equivalent(row[:3],[pin['physical_uuid'],'IcebergS3',pin['engine_definition']])
                    return stats
                for warmup in (True,False,False,False):
                    for start,end in [(0,16),(250,270),(0,1024)]:
                        # Rotate order across samples to avoid always timing the pin last.
                        routes=[('arrival','catalogue'),('clustered','catalogue'),('clustered','pin')]
                        if len(report['cases'])%2:routes.reverse()
                        for layout,route in routes:
                            began=time.perf_counter_ns();current=observe(layout)
                            snapshot=docs[layout]['metadata']['current-snapshot-id']
                            equivalent(current['metadata']['table-uuid'],docs[layout]['metadata']['table-uuid'])
                            if snapshot not in [s['snapshot-id'] for s in current['metadata']['snapshots']]:raise ValueError('Snapshot expired')
                            settings={'iceberg_snapshot_id':str(snapshot)}
                            if route=='pin':
                                equivalent(current['metadata-location'],pin['pin']['metadata_location'])
                                guard=physical();relation='default.pinned'
                            else:
                                relation='exp_ice.`logs.'+layout+'`'
                                columns,guard=client.rows('DESCRIBE TABLE '+relation,settings)
                                equivalent([r[:2] for r in columns],expected_schema)
                            rows,stats=client.rows(f'SELECT process.value.pid.value.value AS pid,event.value.action.value AS action,event.value.dataset.value AS dataset FROM {relation} WHERE process.value.pid.value.value>={start} AND process.value.pid.value.value<{end} ORDER BY pid',settings)
                            elapsed=time.perf_counter_ns()-began
                            equivalent(rows,[[i,'a','test.raw'] for i in range(start,end)])
                            files=4 if end==1024 else 1 if layout=='clustered' and end==16 else 2
                            report['cases'].append(dict(warmup=warmup,layout=layout,route=route,window=[start,end],wall_ns=elapsed,host_catalogue_requests=1,schema_query_id=guard['query_id'],files=files,**stats))
                report['counters']=client.counters();require_counters(report['counters'],report['cases'])
                save(args.output/'report.json',report)
                # New head with duplicate logical values in distinct physical files.
                ice.import_files(paths['arrival'],'clustered')
                advanced=observe('clustered');save(args.output/'advanced.json',advanced)
                old=meta['current-snapshot-id'];new=advanced['metadata']['current-snapshot-id']
                if new==old:raise ValueError('Append did not advance snapshot')
                if doc['metadata-location'] not in [e['metadata-file'] for e in advanced['metadata'].get('metadata-log',[])]:raise ValueError('Original metadata absent from history')
                physical()
                peer_path=args.output/'peer-pin.json'
                peer_env=dict(os.environ,RSIGMA_PIN_INPUT=str((args.output/'advanced.json').resolve()),RSIGMA_PIN_OUTPUT=str(peer_path.resolve()))
                subprocess.run([str(args.exporter.resolve()),'--exact','export_peer_read_pin_fixture','--ignored'],env=peer_env,check=True,timeout=30,capture_output=True)
                peer=json.loads(peer_path.read_text())
                if peer['physical_uuid']==pin['physical_uuid']:raise ValueError('Peer UUID was reused')
                client.raw(peer['ddl'],{'iceberg_snapshot_id':str(new)})
                report['peer_pin']=peer
                report['controls']['concurrent_pins']='two schema-inferred read aliases at the same root, independent metadata pointers and snapshots'
                sql='SELECT process.value.pid.value.value AS pid,event.value.action.value AS action,event.value.dataset.value AS dataset FROM {} ORDER BY pid'
                for label,relation,snapshot,copies in [('old','default.pinned',old,1),('new','default.peer_pin',new,2),('old-again','default.pinned',old,1)]:
                    rows,stats=client.rows(sql.format(relation),{'iceberg_snapshot_id':str(snapshot)})
                    equivalent(rows,[[i,'a','test.raw'] for i in range(1024) for _ in range(copies)])
                    report['controls'][label]=stats
                dropped=services.session.delete(base+'clustered',headers=headers,timeout=5);dropped.raise_for_status()
                reply=services.session.get(base+'clustered',headers=headers,timeout=5)
                equivalent(reply.status_code,404)
                report['controls']['removed_catalogue']='fresh GET HTTP404; no further guarded scan; later raw reads are admin-only lifecycle diagnostics'
                report['controls']['immutable_setting']=require_immutable_setting_refusal(lambda:client.raw("ALTER TABLE default.pinned MODIFY SETTING iceberg_metadata_file_path='metadata/missing.json'"))
                client.raw('RENAME TABLE default.pinned TO default.original_pin')
                try:
                    client.raw('CREATE TABLE default.pinned AS default.original_pin')
                except EngineError as error:
                    if not all(t in str(error) for t in ('Antalya HTTP 500:', 'Code: 57.', 'Iceberg table with path', '(TABLE_ALREADY_EXISTS)')):raise
                    report['controls']['schema_copy_refusal']='expected code57 for CREATE TABLE AS with copied columns; not a read-alias concurrency restriction'
                else:raise ValueError('Expected pinned-build schema-copy refusal')
                client.raw('CREATE TABLE default.pinned AS default.original_pin ENGINE=Memory')
                replacement=client.rows("SELECT toString(uuid),engine FROM system.tables WHERE database='default' AND name='pinned'")[0]
                if len(replacement)!=1 or replacement[0][0]==pin['physical_uuid']:
                    raise ValueError('Physical replacement was invisible')
                equivalent(replacement[0][1],'Memory')
                report['controls']['physical_replacement']='same schema, different physical UUID/engine; no data query on replacement'
                # Qualification of our owned read-table lifecycle: DROP must not
                # delete the retained metadata, manifest chain or imported files.
                objects=set(paths['arrival']+paths['clustered']+[doc['metadata-location'],advanced['metadata-location']])
                for snap in advanced['metadata']['snapshots']:
                    manifest_list=snap['manifest-list'];objects.add(manifest_list)
                    manifests=client.rows(f"SELECT manifest_path FROM {s3(manifest_list,'Avro')}")[0]
                    objects.update(row[0] for row in manifests)
                endpoint='http://'+ice.address(ice.s3)+':9000/'
                def hashes():
                    result={}
                    for path in sorted(objects):
                        response=subprocess.run(['curl','-fsS','--max-time','5','--noproxy','*','--aws-sigv4','aws:amz:us-east-1:s3','--user','rsigmaprobe:rsigmaprobe-secret',endpoint+path.removeprefix('s3://')],check=True,capture_output=True,timeout=10)
                        result[path]=hashlib.sha256(response.stdout).hexdigest()
                    return result
                before=hashes()
                client.raw('DROP TABLE default.peer_pin SYNC')
                equivalent(hashes(),before)
                survivor,_=client.rows(sql.format('default.original_pin'),{'iceberg_snapshot_id':str(old)})
                equivalent(survivor,[[i,'a','test.raw'] for i in range(1024)])
                report['controls']['peer_drop_survivor']='dropping the newer peer preserves all objects and the old alias results'
                client.raw('DROP TABLE default.original_pin SYNC')
                equivalent(hashes(),before)
                report['controls']['drop_preserves_objects']=before
                client.raw('DROP TABLE default.pinned SYNC')
                client.raw(pin['ddl'],{'iceberg_snapshot_id':str(old)})
                rows,_=client.rows(sql.format('default.pinned'),{'iceberg_snapshot_id':str(old)})
                equivalent(rows,[[i,'a','test.raw'] for i in range(1024)])
                report['controls']['quiescent_recreate']='root reusable after DROP SYNC; original snapshot rows preserved'
                report['counters']=client.counters();require_counters(report['counters'],report['cases'])
        report['complete']=True
    except BaseException as error:
        report['failure']={'type':type(error).__name__,'details':failure_details(error)}
        raise
    finally:save(args.output/'report.json',report)


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--files',type=Path,required=True);p.add_argument('--exporter',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    run(p.parse_args())
