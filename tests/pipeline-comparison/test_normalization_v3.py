"""Independent v3 artifact/adapter boundaries; live campaigns run the real binary."""
import copy
import json
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET

import normalization
from failures import CorruptionFailure, FailureContext, IdentityFailure, ProtocolFailure
from runtime import json_response


def artifacts(root, statuses=('accepted',)*4):
    source=root/'input.windows.jsonl'; source.write_bytes(b'{"fixture":"input"}\n')
    payloads=[{'@timestamp':'2026-11-25T10:00:00.000000000Z','event':{'code':'10'},
               'host':{'name':'ws'},'process':{'pid':42}} for _ in statuses]
    records=[{'occurrence':f'{"b"*64}:{i}','ordinal':i,'status':status,'profile':'sysmon/10',
              'fields':payloads[i] if status=='accepted' else {},'issues':[], 'raw':{}}
             for i,status in enumerate(statuses)]
    output=root/'events.ndjson'
    output.write_text(''.join(json.dumps(p)+'\n' for p,status in zip(payloads,statuses) if status=='accepted'))
    outcomes=root/'outcomes.ndjson'; outcomes.write_text(''.join(json.dumps(r)+'\n' for r in records))
    layout=root/'layout.json'; layout.write_text(json.dumps({'format':'normalizr-artifact-layout/1',
        'schema_id':'normalizr.windows-zeek/3','schema_sha256':'a'*64,'encoding':'jsonl'}))
    receipt={'id':'b'*64,'source':'file:'+str(source.resolve()),'input_bytes':source.stat().st_size,
        'contract':'normalizr.event/3','mapping':'windows-zeek/3','schema_id':'normalizr.windows-zeek/3',
        'schema_sha256':'a'*64,'implementation_sha256':'c'*64,'format':'windows_json','output_format':'jsonl',
        'input_sha256':normalization.digest(source),'output_sha256':normalization.digest(output),
        'outcomes_sha256':normalization.digest(outcomes),'layout_sha256':normalization.digest(layout),
        'records':len(statuses),**{s:statuses.count(s) for s in ['accepted','rejected','unsupported']}}
    return source,output,receipt,records


class ArtifactTests(unittest.TestCase):
    def test_actual_payloads_pair_with_accepted_outcomes_without_losing_ordinals(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source,output,receipt,records=artifacts(root,('accepted','rejected','accepted','unsupported'))
            normalization.verify_receipt(receipt,source,output,require_all_accepted=False)
            rows,actual,counts=normalization.read_artifacts(root,receipt)
            self.assertEqual(actual,records)
            self.assertEqual([r['event_id'] for r in rows],[f'{"b"*64}:0',f'{"b"*64}:2'])
            self.assertEqual(counts,{'accepted':2,'rejected':1,'unsupported':1})
            self.assertEqual(rows[0]['process'],{'pid':42})
            self.assertNotIn('raw',rows[0])

    def test_receipt_binds_all_artifacts_and_refuses_prior_contracts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source,output,receipt,_=artifacts(root)
            normalization.verify_receipt(receipt,source,output)
            for name in ['events.ndjson','outcomes.ndjson','layout.json']:
                path=root/name;before=path.read_bytes();path.write_bytes(before+b' ')
                with self.subTest(name=name),self.assertRaises(CorruptionFailure):
                    normalization.verify_receipt(receipt,source,output)
                path.write_bytes(before)
            for key,value in [('contract','normalizr.event/2'),('mapping','windows-zeek/2'),('output_format','parquet'),('schema_id','other')]:
                with self.subTest(key=key),self.assertRaises(normalization.PipelineFailure):
                    normalization.verify_receipt(dict(receipt,**{key:value}),source,output)

    def test_semantic_payload_or_ordinal_corruption_is_refused_even_with_new_digests(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            for mutation in ['payload','float_payload','ordinal','occurrence','extra','missing']:
                source,output,receipt,records=artifacts(root)
                if mutation in ('payload','float_payload'):
                    lines=output.read_text().splitlines();payload=json.loads(lines[1]);payload['process']['pid']=999 if mutation=='payload' else 42.0
                    lines[1]=json.dumps(payload);output.write_text('\n'.join(lines)+'\n')
                elif mutation=='extra': output.write_text(output.read_text()+output.read_text().splitlines()[0]+'\n')
                elif mutation=='missing': output.write_text('\n'.join(output.read_text().splitlines()[:-1])+'\n')
                else:
                    records[1][mutation]=0 if mutation=='ordinal' else f'{"b"*64}:0'
                    (root/'outcomes.ndjson').write_text(''.join(json.dumps(r)+'\n' for r in records))
                receipt['output_sha256']=normalization.digest(output)
                receipt['outcomes_sha256']=normalization.digest(root/'outcomes.ndjson')
                normalization.verify_receipt(receipt,source,output)
                with self.subTest(mutation=mutation),self.assertRaises(normalization.PipelineFailure):
                    normalization.read_artifacts(root,receipt)

    def test_duplicate_wire_keys_and_nonfinite_values_are_refused(self):
        for text in ['{"host":{"name":"a","name":"b"}}','{"n":NaN}','{"n":Infinity}','{"n":1e400}']:
            with self.subTest(text=text),self.assertRaises(ProtocolFailure):
                json_response(text,FailureContext('fixture'))


class AdapterTests(unittest.TestCase):
    def test_fixture_adapter_keeps_attributes_data_order_and_source_paths(self):
        event=ET.fromstring('''<Event xmlns="http://schemas.microsoft.com/win/2004/08/events/event"><System><EventID>10</EventID><EventRecordID>42</EventRecordID><TimeCreated SystemTime="2026-11-25T10:00:00Z"/><Provider Name="Microsoft-Windows-Sysmon"/><Correlation/></System><EventData><Data Name="TargetImage">C:\\Windows\\lsass.exe</Data><Data Name="Empty"></Data></EventData></Event>''')
        value=normalization.fixture_windows_json(event)
        self.assertEqual(value['_evtx']['record_id'],42)
        self.assertEqual(value['_evtx']['timestamp'],'2026-11-25T10:00:00Z')
        system=value['_evtx']['data']['Event']['System']
        self.assertEqual(system['Provider'],{'#attributes':{'Name':'Microsoft-Windows-Sysmon'}})
        self.assertEqual(system['EventID'],'10')
        self.assertEqual(value['_evtx']['data']['Event']['EventData']['Data'],[
            {'#attributes':{'Name':'TargetImage'},'#text':'C:\\Windows\\lsass.exe'},
            {'#attributes':{'Name':'Empty'},'#text':''}])
        duplicate=copy.deepcopy(event);duplicate.find('{'+normalization.NAMESPACE+'}System').append(copy.deepcopy(duplicate.find('.//{'+normalization.NAMESPACE+'}EventID')))
        with self.assertRaises(normalization.SchemaFailure): normalization.fixture_windows_json(duplicate)


if __name__=='__main__': unittest.main()
