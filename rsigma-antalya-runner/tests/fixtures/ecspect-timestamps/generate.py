"""Generate original SDK timestamp companion witnesses without datetime coercion."""
from pathlib import Path
import argparse, copy, hashlib, json
import ecspect_sdk
from ecspect_sdk import AnalyticsSchema, Profile, Publication, _native
from ecspect_sdk.analytics_schema import canonical
from ecspect_sdk.analytics_errors import AnalyticsSchemaError
from ecspect_sdk.analytics_values import encode_timestamp
import pyarrow as pa
import pyarrow.parquet as pq
parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True);parser.add_argument('--base',type=Path,required=True);args=parser.parse_args();out=args.output;out.mkdir()
base=json.loads(args.base.read_text());ts={'type':'timestamp_ns'}
values=['1970-01-01T00:00:00Z','1969-12-31t23:59:59.999999999z','2024-02-29T01:02:03.123456789+02:30','2024-02-29T01:02:03.123456-23:59','1677-09-21T00:12:43.145224192Z','2262-04-11T23:47:16.854775807Z','2000-02-29T00:00:00+00:00','1900-03-01T00:00:00-01:00']
def integer_type(ty, replacement=pa.int64()):
 if pa.types.is_timestamp(ty):return replacement
 if pa.types.is_struct(ty):return pa.struct([pa.field(f.name,integer_type(f.type,replacement),nullable=f.nullable) for f in ty])
 if pa.types.is_list(ty):return pa.list_(pa.field(ty.value_field.name,integer_type(ty.value_type,replacement),nullable=ty.value_field.nullable))
 return ty
for mode in ["fields","clock","nested"]:
 clock=mode=="clock"
 descriptor=copy.deepcopy(base);props=descriptor['layout']['properties'];props.update(when=ts,times={'type':'list','items':ts})
 if clock:props['@timestamp']=ts
 if mode=='nested':
  arms=[ts,{'type':'bool'}];props['choice']={'type':'variant','arms':{'v_'+hashlib.sha256(canonical(a)).hexdigest():a for a in arms}};props['wrapped']={'type':'list','scalar_or_list':True,'items':ts}
 schema=AnalyticsSchema(profile=Profile(**descriptor['profile']),layout=descriptor['layout'],dataset=descriptor['dataset'],source_pins=descriptor['source_pins']);events=[];rows=[]
 for i,value in enumerate(values+[None,'missing']):
  document={'@timestamp':'1970-01-01T00:00:01Z','ecs':{'version':'9.5.0'},'ecspect':{'class':'authentication','activity':'logon'},'event':{'dataset':'identity.events','kind':'event','id':str(i)},'user':{'id':'42'}}
  if value!='missing':document.update(when=value,times=None if value is None else [None,value,values[0]])
  if mode=='nested':document.update(choice=value if isinstance(value,str) and value!='missing' else True,wrapped=value if i%2==0 else [None,values[0]])
  if mode=='nested' and value=='missing':document.pop('wrapped')
  if clock:document['@timestamp']=['1970-01-01t02:30:01+02:30','1969-12-31T23:59:59.999999Z'][i%2]
  publication=Publication(tenant='a',producer='p',occurrence_id=str(i),document=document);row=schema.encode(publication)
  assert canonical(schema.decode(row).model_dump(mode='json'))==canonical(publication.model_dump(mode='json'))
  rows.append(row);events.append(publication.model_dump(mode='json'))
 directory=out/mode;directory.mkdir();table=pa.Table.from_pylist(rows,schema=schema.arrow_schema());pq.write_table(table,directory/'native.parquet');back=pq.read_table(directory/'native.parquet');assert back.equals(table)
 ints=back.cast(pa.schema([pa.field(f.name,integer_type(f.type),nullable=f.nullable) for f in back.schema]))
 for row,event in zip(ints.to_pylist(),events):assert canonical(schema.decode(row).model_dump(mode='json'))==canonical(event)
 (directory/'descriptor.json').write_bytes(canonical(schema.descriptor));(directory/'events.json').write_bytes(canonical(events));(directory/'arrow-schema.txt').write_text(str(table.schema));(directory/'schema-id.txt').write_text(schema.schema_id+'\n')
 if clock:
  precision=[]
  for name,text in [('positive-nanosecond','1970-01-01T00:00:00.000000001Z'),('negative-nanosecond','1969-12-31T23:59:59.999999999Z')]:
   event=copy.deepcopy(events[0]);event['occurrence_id']=name;event['document']['event']['id']=name;event['document']['@timestamp']=text
   publication=Publication(**event);row=schema.encode(publication);assert canonical(schema.decode(row).document)==canonical(event['document']);precision.append(row)
  pq.write_table(pa.Table.from_pylist(precision,schema=schema.arrow_schema()),directory/'precision.parquet')
  continue
 if mode=='nested':continue
 wrong=table.slice(8,2);wrong=wrong.cast(pa.schema([pa.field(f.name,integer_type(f.type,pa.timestamp('us',tz='UTC')),nullable=f.nullable) for f in wrong.schema]));pq.write_table(wrong,directory/'wrong-scale.parquet')
 controls=[]
 def invalid(name, value, instant=0):
  row=copy.deepcopy(rows[0]);row['occurrence_id']=name;row['document']['event']['id']=name;row['document']['when']={'instant':instant,'original':value}
  try:schema.decode(row)
  except AnalyticsSchemaError:pass
  else:raise ValueError('SDK accepted '+name)
  controls.append(row)
 for name,value in {'unknown-offset':'1970-01-01T00:00:00-00:00','invalid-day':'1900-02-29T00:00:00Z','invalid-month':'1970-13-01T00:00:00Z','leap-second':'1970-01-01T00:00:60Z','hour':'1970-01-01T24:00:00Z','offset-hour':'1970-01-01T00:00:00+24:00','offset-minute':'1970-01-01T00:00:00+00:60','year-zero':'0000-01-01T00:00:00Z','overflow-max':'2262-04-11T23:47:16.854775808Z','overflow-min':'1677-09-21T00:12:43.145224191Z','fraction-ten':'1970-01-01T00:00:00.0000000000Z','trailing-newline':'1970-01-01T00:00:00Z\n','empty':'','mismatch':values[2]}.items():invalid(name,value)
 pq.write_table(pa.Table.from_pylist(controls,schema=schema.arrow_schema()),out/'controls.parquet');(out/'controls.json').write_text(json.dumps([r['occurrence_id'] for r in controls],indent=2)+'\n')
source=Path(ecspect_sdk.__file__).parent
provenance={'pyarrow_version':pa.__version__,'sdk_sources':{'ecspect_sdk/'+p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(source.glob('*.py'))},'native_sha256':hashlib.sha256(Path(_native.__file__).read_bytes()).hexdigest(),'publication_roundtrips':32,'parquet_roundtrips':30,'sdk_refusals':len(controls),'files':{str(p.relative_to(out)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(out.rglob('*')) if p.is_file()}}
(out/'provenance.json').write_text(json.dumps(provenance,indent=2)+'\n');print('32 SDK roundtrips, 30 Parquet roundtrips and',len(controls),'SDK refusals')
