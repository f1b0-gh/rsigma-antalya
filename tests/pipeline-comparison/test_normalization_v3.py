"""Independent v3 artifact/adapter boundaries; live campaigns run the real binary."""
import copy
import hashlib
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


def compact_artifacts(root, statuses=('accepted', 'rejected', 'unsupported', 'accepted')):
    directory = root / 'object'
    directory.mkdir(exist_ok=True)
    source, output, receipt, expanded = artifacts(directory, statuses)
    raw = {'version': 'normalizr.raw/1', 'source': receipt['source'],
           'input_sha256': receipt['input_sha256'], 'input_bytes': receipt['input_bytes'],
           'format': receipt['format']}
    raw['id'] = hashlib.sha256(normalization.canonical_json([
        raw[key] for key in ('version', 'source', 'input_sha256', 'input_bytes', 'format')
    ]).encode()).hexdigest()
    receipt['evidence'] = {'format': 'normalizr.evidence/1', 'raw_receipt_id': raw['id']}
    raw_dir = root / '.raw' / raw['id']; raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / 'receipt.json').write_text(json.dumps(raw))
    (root / '.sources').mkdir(exist_ok=True)
    (root / '.sources' / raw['input_sha256']).write_bytes(source.read_bytes())
    compact = []
    payload_row = 0
    for record in expanded:
        entry = {key: value for key, value in record.items() if key not in ('occurrence', 'raw')}
        if entry['status'] == 'accepted':
            payload = entry.pop('fields')
            entry.update(payload_row=payload_row,
                         payload_sha256=hashlib.sha256(normalization.canonical_json(payload).encode()).hexdigest())
            payload_row += 1
        compact.append(entry)
    write_outcomes(directory, receipt, compact)
    return source, output, receipt, compact


def write_outcomes(directory, receipt, records):
    path = directory / 'outcomes.ndjson'
    path.write_text(''.join(json.dumps(record) + '\n' for record in records))
    receipt['outcomes_sha256'] = normalization.digest(path)


class CompactArtifactTests(unittest.TestCase):
    def test_profiles_and_raw_input_ownership_are_versioned_together(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source, output, receipt, _ = compact_artifacts(root)
            for field in ('contract', 'mapping', 'schema_id'):
                wrong = dict(receipt)
                wrong[field] = wrong[field].replace('/3', '/4')
                with self.subTest(field=field), self.assertRaises(normalization.PipelineFailure):
                    normalization.verify_receipt(wrong, source, output, require_all_accepted=False)
            for field in ('contract', 'mapping', 'schema_id'):
                receipt[field] = receipt[field].replace('/3', '/4')
            layout_path = output.parent / 'layout.json'
            layout = json.loads(layout_path.read_bytes())
            layout['schema_id'] = receipt['schema_id']
            layout_path.write_text(json.dumps(layout))
            receipt['layout_sha256'] = normalization.digest(layout_path)
            with self.assertRaises(normalization.PipelineFailure):
                normalization.verify_receipt(receipt, source, output, require_all_accepted=False)
            prior = root / '.raw' / receipt['evidence']['raw_receipt_id']
            raw = json.loads((prior / 'receipt.json').read_bytes())
            raw['version'] = 'normalizr.raw/2'
            identity = [raw[key] for key in ('version', 'source', 'input_sha256', 'input_bytes', 'format')]
            raw['id'] = hashlib.sha256(normalization.canonical_json(identity + [None]).encode()).hexdigest()
            directory = prior.with_name(raw['id'])
            directory.mkdir()
            (directory / 'receipt.json').write_text(json.dumps(raw))
            receipt['evidence']['raw_receipt_id'] = raw['id']
            normalization.verify_receipt(receipt, source, output, require_all_accepted=False)
            raw['site'] = 'forged'
            (directory / 'receipt.json').write_text(json.dumps(raw))
            with self.assertRaises(normalization.PipelineFailure):
                normalization.verify_receipt(receipt, source, output, require_all_accepted=False)

    def test_compact_references_preserve_duplicates_and_original_ordinals(self):
        with tempfile.TemporaryDirectory() as temporary:
            source, output, receipt, _ = compact_artifacts(Path(temporary))
            normalization.verify_receipt(receipt, source, output, require_all_accepted=False)
            rows, outcomes, counts = normalization.read_artifacts(output.parent, receipt)
            self.assertEqual([row['event_id'] for row in rows], [f'{receipt["id"]}:0', f'{receipt["id"]}:3'])
            self.assertEqual(outcomes[0]['fields'], outcomes[3]['fields'])
            self.assertEqual(counts, {'accepted': 2, 'rejected': 1, 'unsupported': 1})

    def test_compact_unsupported_inventory_has_no_payload_rows(self):
        with tempfile.TemporaryDirectory() as temporary:
            source, output, receipt, _ = compact_artifacts(Path(temporary), ('unsupported',) * 4)
            normalization.verify_receipt(receipt, source, output, require_all_accepted=False)
            rows, outcomes, counts = normalization.read_artifacts(output.parent, receipt)
            self.assertEqual(rows, [])
            self.assertEqual(len(outcomes), 4)
            self.assertEqual(counts['unsupported'], 4)

    def test_unknown_evidence_or_missing_raw_dependencies_are_refused(self):
        for mutation in ('version', 'null', 'raw_id', 'raw_missing', 'raw_locator', 'raw_identity', 'blob', 'raw_symlink'):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                source, output, receipt, _ = compact_artifacts(root)
                raw = root / '.raw' / receipt['evidence']['raw_receipt_id'] / 'receipt.json'
                if mutation == 'version': receipt['evidence']['format'] = 'normalizr.evidence/99'
                elif mutation == 'null': receipt['evidence'] = None
                elif mutation == 'raw_id': receipt['evidence']['raw_receipt_id'] = '../escape'
                elif mutation == 'raw_missing': raw.unlink()
                elif mutation == 'raw_locator':
                    data = json.loads(raw.read_text()); data['source'] += '-changed'; raw.write_text(json.dumps(data))
                elif mutation == 'raw_identity':
                    data = json.loads(raw.read_text()); data['id'] = '0' * 64
                    raw.parent.rename(raw.parent.with_name(data['id']))
                    raw = raw.parent.with_name(data['id']) / 'receipt.json'
                    raw.write_text(json.dumps(data)); receipt['evidence']['raw_receipt_id'] = data['id']
                elif mutation == 'blob': (root / '.sources' / receipt['input_sha256']).write_bytes(b'changed')
                elif mutation == 'raw_symlink':
                    target = root / 'other.json'; target.write_bytes(raw.read_bytes()); raw.unlink(); raw.symlink_to(target)
                with self.assertRaises(normalization.PipelineFailure):
                    normalization.verify_receipt(receipt, source, output, require_all_accepted=False)

    def test_bad_references_are_refused_even_after_artifact_hashes_are_updated(self):
        for mutation in ('reused', 'bool', 'missing', 'hash', 'ordinal', 'mixed', 'unknown',
                         'diagnostics', 'extra_payload', 'payload', 'missing_payload', 'missing_declaration'):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temporary:
                source, output, receipt, records = compact_artifacts(Path(temporary))
                if mutation == 'reused': records[3]['payload_row'] = 0
                elif mutation == 'bool': records[0]['payload_row'] = False
                elif mutation == 'missing': del records[0]['payload_sha256']
                elif mutation == 'hash': records[0]['payload_sha256'] = '0' * 64
                elif mutation == 'ordinal': records[3]['ordinal'] = 2
                elif mutation == 'mixed': records[0]['fields'] = {'forged': 'payload'}
                elif mutation == 'unknown': records[0]['unrecognized'] = 1
                elif mutation == 'diagnostics': records[0]['issues'] = ['not admitted']
                elif mutation == 'extra_payload': output.write_text(output.read_text() + output.read_text().splitlines()[0] + '\n')
                elif mutation == 'payload':
                    payloads = [json.loads(line) for line in output.read_text().splitlines()]
                    payloads[0]['host']['name'] = 'changed'
                    output.write_text(''.join(json.dumps(row) + '\n' for row in payloads))
                elif mutation == 'missing_payload': output.write_text(output.read_text().splitlines()[0] + '\n')
                elif mutation == 'missing_declaration': del receipt['evidence']
                write_outcomes(output.parent, receipt, records)
                receipt['output_sha256'] = normalization.digest(output)
                normalization.verify_receipt(receipt, source, output, require_all_accepted=False)
                with self.assertRaises(normalization.PipelineFailure):
                    normalization.read_artifacts(output.parent, receipt)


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
