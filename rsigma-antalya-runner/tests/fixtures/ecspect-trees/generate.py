from pathlib import Path
import copy,hashlib,json,argparse
import ecspect_sdk
from ecspect_sdk import _native
import pyarrow as pa
import pyarrow.parquet as pq
from ecspect_sdk import AnalyticsSchema,Profile,Publication
from ecspect_sdk.analytics_schema import canonical
parser=argparse.ArgumentParser(description='Generate retained SDK tree fixtures and validate roundtrips.');parser.add_argument('--output',type=Path,required=True);out=parser.parse_args().output;out.mkdir()
base=json.loads((Path(__file__).resolve().parent.parent/'ecspect-scalar/descriptor.json').read_text())
missing=object();values=[missing,None,{},[],{'a/b~c':[None,True,-1,18446744073709551615,-0.0,{'name':'A'}]},['x',1.5],18446744073709551615,-0.0]
for pooled in [False,True]:
 descriptor=copy.deepcopy(base);tree={'type':'tree','unsigned':'uint64_decimal'};descriptor['layout']['properties']['payload']=tree
 if pooled:descriptor['layout']['properties'].update(aux=tree,many={'type':'list','scalar_or_list':True,'items':{'type':'object','properties':{'branch':tree}}})
 schema=AnalyticsSchema(profile=Profile(**descriptor['profile']),layout=descriptor['layout'],dataset=descriptor['dataset'],source_pins=descriptor['source_pins']);rows=[];events=[]
 for i,value in enumerate(values):
  document={'@timestamp':'1970-01-01T00:00:01Z','ecs':{'version':'9.5.0'},'ecspect':{'class':'authentication','activity':'logon'},'event':{'dataset':'identity.events','kind':'event','id':str(i)},'user':{'id':'42'}}
  if value is not missing:
   document['payload']=value
   if pooled:document.update(aux={'nested':value},many={'branch':value} if i==4 else [{'branch':value},{'branch':'x'}])
  publication=Publication(tenant='a',producer='p',occurrence_id=str(i),document=document);row=schema.encode(publication)
  assert canonical(schema.decode(row).model_dump(mode='json'))==canonical(publication.model_dump(mode='json'))
  rows.append(row);events.append(publication.model_dump(mode='json'))
 directory=out/('pooled' if pooled else 'unpooled');directory.mkdir();table=pa.Table.from_pylist(rows,schema=schema.arrow_schema());pq.write_table(table,directory/'native.parquet');back=pq.read_table(directory/'native.parquet');assert back.equals(table)
 for row,event in zip(back.to_pylist(),events):assert canonical(schema.decode(row).model_dump(mode='json'))==canonical(event)
 (directory/'events.json').write_bytes(canonical(events));(directory/'descriptor.json').write_bytes(canonical(schema.descriptor));(directory/'arrow-schema.txt').write_text(str(table.schema));(directory/'schema-id.txt').write_text(schema.schema_id+'\n')
 print(directory.name,schema.schema_id,len(rows),table.num_rows,flush=True)
 if pooled:
  appended=copy.deepcopy(rows[6]);appended['producer']='new-producer';pq.write_table(pa.Table.from_pylist([appended],schema=schema.arrow_schema()),directory/'append.parquet')

from ecspect_sdk.analytics_errors import AnalyticsSchemaError
p=out/'unpooled';descriptor=json.loads((p/'descriptor.json').read_text());schema=AnalyticsSchema(profile=Profile(**descriptor['profile']),layout=descriptor['layout'],dataset=descriptor['dataset'],source_pins=descriptor['source_pins']);base=pq.read_table(p/'native.parquet').to_pylist()[4];nodes=base['document']['payload'];controls=out/'controls';controls.mkdir();cases=[]
def add(name,transform,valid):
 row=copy.deepcopy(base);row['occurrence_id']=name;row['document']['event']['id']=name;transform(row['document']['payload']);accepted=True;value=None
 try:value=schema.decode(row).document['payload']
 except AnalyticsSchemaError:accepted=False
 assert accepted==valid,(name,accepted)
 cases.append((name,row,valid,value))
add('reordered',lambda n:n.reverse(),True)
def sparse(n):
 mapping={r['id']:(0 if r['id']==0 else 2**63-1-r['id']*17) for r in n}
 for r in n:
  r['id']=mapping[r['id']]
  if r['parent'] is not None:r['parent']=mapping[r['parent']]
 n.reverse()
add('sparse',sparse,True)
add('self_cycle',lambda n:n[1].update(parent=n[1]['id']),False)
add('orphan',lambda n:n[1].update(parent=900),False)
add('duplicate_id',lambda n:n.append(copy.deepcopy(n[1])),False)
def duplicate_key(n):
 child=copy.deepcopy(n[1]);child['id']=900;n.append(child)
add('duplicate_key',duplicate_key,False)
add('array_gap',lambda n:next(r for r in n if r['index']==0).update(index=999),False)
add('scalar_parent',lambda n:n[1].update(parent=next(r['id'] for r in n if r['kind']=='int64')),False)
add('hidden_payload',lambda n:n[0].update(string_value='hidden'),False)
add('missing_payload',lambda n:next(r for r in n if r['kind']=='float64').update(float_value=None),False)
add('unknown_kind',lambda n:n[0].update(kind='unknown'),False)
add('negative_id',lambda n:n[1].update(id=-1),False)
add('empty',lambda n:n.clear(),False)
add('missing_parent',lambda n:n[1].update(parent=None),False)
add('root_index',lambda n:n[0].update(index=0),False)
add('nan',lambda n:next(r for r in n if r['kind']=='float64').update(float_value=float('nan')),False)
table=pa.Table.from_pylist([r for _,r,_,_ in cases],schema=schema.arrow_schema());pq.write_table(table,controls/'native.parquet')
(controls/'expected.json').write_text(json.dumps({name:{'accepted':valid,'value':value} for name,_,valid,value in cases},sort_keys=True,indent=2)+'\n')
print(len(cases),'SDK-verified controls; valid',sum(v for _,_,v,_ in cases),'invalid',sum(not v for _,_,v,_ in cases))

p=out/'pooled';descriptor=json.loads((p/'descriptor.json').read_text());schema=AnalyticsSchema(profile=Profile(**descriptor['profile']),layout=descriptor['layout'],dataset=descriptor['dataset'],source_pins=descriptor['source_pins']);base=pq.read_table(p/'native.parquet').to_pylist()[4];pool='fragments_uint64_decimal';pool_cases=[]
def invalid_pool(name, mutate):
 row=copy.deepcopy(base);row['occurrence_id']=name;row['document']['event']['id']=name;mutate(row)
 try:schema.decode(row)
 except AnalyticsSchemaError:pass
 else:raise ValueError('SDK accepted invalid pool '+name)
 pool_cases.append(row)
invalid_pool('reused_reference',lambda r:r['document'].update(aux=r['document']['payload']))
invalid_pool('wrong_path',lambda r:r[pool][0].update(path='/wrong'))
invalid_pool('negative_reference',lambda r:r['document'].update(payload=-1))
invalid_pool('largest_reference',lambda r:r['document'].update(payload=2**63-1))
invalid_pool('outside_reference',lambda r:r['document'].update(payload=len(r[pool])))
invalid_pool('unused_entry',lambda r:r[pool].append(copy.deepcopy(r[pool][0])))
invalid_pool('empty_nodes',lambda r:r[pool][0]['nodes'].clear())
invalid_pool('descendant_sidecar',lambda r:r['null_paths'].append('/payload/a~1b~0c/0'))
invalid_pool('indexed_scalar_path',lambda r:next(e for e in r[pool] if e['path']=='/many/branch').update(path='/many/0/branch'))
pq.write_table(pa.Table.from_pylist(pool_cases,schema=schema.arrow_schema()),out/'pool-controls.parquet')
(out/'pool-controls.json').write_text(json.dumps([r['occurrence_id'] for r in pool_cases],indent=2)+'\n')
# A scalar wrapper and a variant do not increase logical value depth.
for mode in ['variant','wrapped']:
 descriptor=json.loads((out/'unpooled/descriptor.json').read_text());tree={'type':'tree','unsigned':'uint64_decimal'}
 if mode=='variant':
  arms=[tree,{'type':'string'}];descriptor['layout']['properties']['payload']={'type':'variant','arms':{'v_'+hashlib.sha256(canonical(a)).hexdigest():a for a in arms}}
 else:
  descriptor['layout']['properties']['payload']={'type':'list','scalar_or_list':True,'items':{'type':'object','properties':{'branch':tree}}};descriptor['layout']['properties']['aux']=tree
 schema=AnalyticsSchema(profile=Profile(**descriptor['profile']),layout=descriptor['layout'],dataset=descriptor['dataset'],source_pins=descriptor['source_pins']);document=json.loads((out/'unpooled/events.json').read_text())[0]['document'];value=1
 for _ in range(63 if mode=='variant' else 62):value={'x':value}
 document['payload']=value if mode=='variant' else {'branch':value}
 publication=Publication(tenant='a',producer='p',occurrence_id='0',document=document);row=schema.encode(publication)
 assert canonical(schema.decode(row).document)==canonical(document)
 directory=out/('depth-'+mode);directory.mkdir();pq.write_table(pa.Table.from_pylist([row],schema=schema.arrow_schema()),directory/'native.parquet');(directory/'descriptor.json').write_bytes(canonical(schema.descriptor))
source=Path(ecspect_sdk.__file__).parent
provenance={'pyarrow_version':pa.__version__,'sdk_sources':{'ecspect_sdk/'+p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(source.glob('*.py'))},'native_sha256':hashlib.sha256(Path(_native.__file__).read_bytes()).hexdigest(),'publication_roundtrips':16,'parquet_roundtrips':16,'topology_controls':16,'pool_refusals':len(pool_cases),'files':{str(p.relative_to(out)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(out.rglob('*')) if p.is_file()}}
(out/'provenance.json').write_text(json.dumps(provenance,indent=2)+'\n')
