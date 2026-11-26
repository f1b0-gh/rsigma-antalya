#!/usr/bin/env python3
"""Audit all 42 opportunities and write a local evidence index; no cross-workload average."""
import argparse
import json
from pathlib import Path
from catalogue import TITLES


def read(path):
    report=json.loads((path/'report.json').read_text())
    if not report.get('complete') or len(report.get('sessions',[]))!=2:
        raise ValueError('Requires two complete sessions: '+str(path))
    return report


def collect(args):
    records=[]
    for directory in (args.logical,args.physical):
        for session in read(directory)['sessions']:
            for scale in session['scales']:
                if scale['rows']==8:continue
                for item in scale['experiments']:
                    records.append(dict(id=item['id'],session=session['session'],rows=scale['rows'],
                        scope=item['scope'],source=str(directory/'report.json'),status=item['status'],
                        measurement=item.get('measurement'),qualification=item['qualification'],preparation=item['preparation']))
    for session in read(args.host)['sessions']:
        records.append(dict(id=39,session=session['session'],rows=0,source=str(args.host/'report.json'),
            scope='Complete converter process versus immutable cached result; query execution excluded',status='measured',
            measurement=session['compilation']['measurement'],cold_cache_fill_ns=session['compilation']['cold_cache_fill_ns']))
        for item in session['scales']:
            if item['rows']==8:continue
            records.append(dict(id=42,session=session['session'],rows=item['rows'],source=str(args.host/'report.json'),
                scope='SQL transfer plus host Rust subprocess; additional host resources',status='measured',measurement=item['measurement']))
    for session in read(args.iceberg)['sessions']:
        for scale in session['scales']:
            if scale['rows']==8:continue
            for name in ('pruning','hot_cold'):
                item=scale[name]
                records.append(dict(id=item['id'],session=session['session'],rows=scale['rows'],source=str(args.iceberg/'report.json'),
                    scope='Immutable pinned four-file Iceberg snapshot',status='measured',measurement=item['measurement']))
    actual={(r['id'],r['session'],r['rows']) for r in records}
    wanted={(i,s,n) for i in range(1,43) for s in (0,1) for n in ([0] if i==39 else [10000,100000,1000000])}
    if actual!=wanted or len(actual)!=len(records):
        raise ValueError('Incomplete or duplicate opportunity evidence: '+str(wanted-actual))
    return records


def run(args):
    records=collect(args)
    args.output.mkdir(parents=True,exist_ok=False)
    (args.output/'index.json').write_text(json.dumps(records,indent=2,sort_keys=True)+'\n')
    lines=['# Experimental opportunity results','',
        'All 42 numbered opportunities have two sessions at the declared scales. This is a catalogue coverage claim, not complete Sigma feature coverage. Each row below compares one isolated candidate with its own baseline. Shared-host load varies; campaigns overlapped in this run, so absolute times cannot be pooled across campaigns. Preparation, writes, storage and additional host CPU are not included in the query ratio.', '',
        'One million events, except compilation cache (one unchanged rule). Median milliseconds; two warmups and seven rotating samples. All successful samples passed their declared count/identity/group or aggregate-witness oracle. See linked raw reports for all samples, plans, setup costs and exclusions.', '',
        '| ID | Opportunity / candidate | Session | Before ms | Candidate ms | Before / candidate |','|---:|---|---:|---:|---:|---:|']
    for r in sorted(records,key=lambda r:(r['id'],r['session'],r['rows'])):
        if r['rows'] not in (0,1000000):continue
        name=TITLES[r['id']-1]
        measurement=r['measurement']
        if not measurement:
            lines.append(f"| {r['id']} | {name} | {r['session']+1} | — | {r['status']} | — |")
            continue
        values=measurement['summaries'];before=values.get('before')
        for route,value in values.items():
            if route in ('before','pysigma_ch','native_sql'):continue
            ratio=before['median_ns']/value['median_ns'] if before else None
            lines.append(f"| {r['id']} | {name} / {route} | {r['session']+1} | {before['median_ns']/1e6:.3f} | {value['median_ns']/1e6:.3f} | {ratio:.2f}× |")
    lines+=['','## Raw evidence','','- Logical predicates: '+str(args.logical/'report.json'),'- Physical/correlation/execution: '+str(args.physical/'report.json'),'- Compilation/hybrid and fresh Elastic references: '+str(args.host/'report.json'),'- Actual Iceberg: '+str(args.iceberg/'report.json'),'','No prototype is promoted automatically. Shared expressions, indexes, JIT and caches can be neutral or slower; retain those observations. Materialized state requires separate lifecycle semantics before production use. The Rust probe implements only one residual predicate and is not a general Sigma engine.']
    (args.output/'results.md').write_text('\n'.join(lines)+'\n')
    print('42 opportunities; '+str(len(records))+' session/scale records; '+str(args.output/'results.md'))

if __name__=='__main__':
    p=argparse.ArgumentParser()
    for name in ('logical','physical','host','iceberg','output'):p.add_argument('--'+name,type=Path,required=True)
    run(p.parse_args())
