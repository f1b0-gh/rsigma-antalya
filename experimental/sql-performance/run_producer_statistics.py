#!/usr/bin/env python3
"""Qualify unchanged Rust writer files through the owned Iceberg importer.

Small full-logical-row diagnostic; not a runner or producer throughput benchmark.
"""
import argparse
import json
import hashlib
from pathlib import Path
import common
from iceberg import Iceberg
from iceberg_runner import IcebergServices, RunnerClient
from iceberg_access import upload, s3, inspect_manifest, require_access_counters
from run_iceberg_runner import save
from harness import equivalent
from iceberg_p0 import require_producer_pruning


def run(args):
    args.output.mkdir(parents=True,exist_ok=False)
    report={'complete':False,'files':[],'scope':__doc__}
    try:
        with IcebergServices(args.output) as services:
            client=RunnerClient(services)
            with Iceberg(services,client,args.output) as ice:
                paths=[]
                for part in range(4):
                    file=args.files/(str(part)+'.parquet');path=f's3://warehouse/staging/producer-{part}.parquet'
                    upload(ice,file,path);paths.append(path)
                    raw,_=client.raw(f"SELECT * FROM {s3(path,'ParquetMetadata')} FORMAT JSON")
                    report['files'].append({'sha256':hashlib.sha256(file.read_bytes()).hexdigest(),'footer':json.loads(raw)['data']})
                ice.import_files(paths,'producer')
                meta=ice.observe('namespaces/logs/tables/producer')['metadata']
                settings={'iceberg_snapshot_id':str(meta['current-snapshot-id'])}
                report['metadata']=meta;report['entries']=inspect_manifest(client,meta)
                report['schema']=client.rows('DESCRIBE TABLE exp_ice.`logs.producer`',settings)[0]
                base="SELECT process.value.pid.value.value AS pid,event.value.action.value AS action,event.value.dataset.value AS dataset FROM exp_ice.`logs.producer`"
                report['queries']=[]
                for start,end in [(0,16),(250,270),(0,1024)]:
                    sql=base+f' WHERE process.value.pid.value.value>={start} AND process.value.pid.value.value<{end} ORDER BY pid'
                    rows,stats=client.rows(sql,settings)
                    equivalent(rows,[[i,'a','test.raw'] for i in range(start,end)])
                    report['queries'].append({'sql':sql,**stats})
                report['counters']=client.counters()
                require_access_counters(report['counters'],[s['query_id'] for s in report['queries']])
                require_producer_pruning(report['counters'],[s['query_id'] for s in report['queries']])
        report['complete']=True
    finally:save(args.output/'report.json',report)


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--files',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    run(p.parse_args())
