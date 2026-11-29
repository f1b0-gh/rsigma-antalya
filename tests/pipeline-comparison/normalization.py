"""Derive public event clocks and verify the actual normalizer's receipts."""
import copy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET
from contract import canonical_json, project
from runtime import CampaignError, command, json_response
from failures import (CorruptionFailure, FailureContext, IdentityFailure, Operation,
                      PipelineFailure, ProtocolFailure, SchemaFailure, UnsupportedFailure, from_exception)
from scenarios import OFFSETS

FIXTURES = Path(__file__).parent / 'fixtures'
NAMESPACE = 'http://schemas.microsoft.com/win/2004/08/events/event'


def digest(path):
    hasher = hashlib.sha256()
    with Path(path).open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            hasher.update(block)
    return hasher.hexdigest()


def compact_evidence(receipt, context):
    if 'evidence' not in receipt:
        return None  # Expanded historical v3 artifacts need their matching verifier.
    evidence = receipt['evidence']
    if (not isinstance(evidence, dict) or set(evidence) != {'format', 'raw_receipt_id'}
            or evidence.get('format') != 'normalizr.evidence/1'):
        raise UnsupportedFailure('unsupported normalization evidence format', context=context)
    identity = evidence['raw_receipt_id']
    if (not isinstance(identity, str) or len(identity) != 64
            or any(char not in '0123456789abcdef' for char in identity)):
        raise IdentityFailure('invalid raw receipt identity', context=context)
    return evidence


def verify_raw_evidence(receipt, output, evidence, context):
    root = Path(output).parent.parent
    raw_directory = root / '.raw' / evidence['raw_receipt_id']
    raw_path = raw_directory / 'receipt.json'
    blob = root / '.sources' / receipt['input_sha256']
    for path in (root / '.raw', raw_directory, raw_path, root / '.sources', blob):
        if path.is_symlink():
            raise IdentityFailure('raw evidence must not use symbolic links', context=context)
    try:
        raw = json_response(bounded_bytes(raw_path), context)
        expected_keys = {'version', 'id', 'source', 'input_sha256', 'input_bytes', 'format'}
        raw_version = 'normalizr.raw/2' if receipt['contract'] == 'normalizr.event/4' else 'normalizr.raw/1'
        if (not isinstance(raw, dict) or set(raw) != expected_keys
                or raw.get('version') != raw_version
                or raw.get('id') != evidence['raw_receipt_id']
                or type(raw.get('input_bytes')) is not int
                or any(raw.get(key) != receipt[key]
                       for key in ('source', 'input_sha256', 'input_bytes', 'format'))):
            raise IdentityFailure('raw receipt disagrees with normalized source', context=context)
        material = [raw[key] for key in ('version', 'source', 'input_sha256', 'input_bytes', 'format')]
        if raw_version == 'normalizr.raw/2':
            material.append(None)  # This fixture supplies no trusted ingestion site.
        identity = hashlib.sha256(canonical_json(material).encode()).hexdigest()
        if identity != raw['id']:
            raise IdentityFailure('raw receipt identity digest mismatch', context=context)
        retained = bounded_bytes(blob)
        if (len(retained) != raw['input_bytes']
                or hashlib.sha256(retained).hexdigest() != raw['input_sha256']):
            raise CorruptionFailure('raw source bytes disagree with receipt', context=context)
    except OSError as error:
        raise from_exception(error, context) from error


def verify_receipt(receipt, source, output, require_all_accepted=True):
    context = FailureContext('normalization_receipt', object_ref=str(source))
    if not isinstance(receipt, dict):
        raise ProtocolFailure('receipt must be an object', context=context)
    profile = (receipt.get('contract'), receipt.get('mapping'), receipt.get('schema_id'))
    historical = ('normalizr.event/3', 'windows-zeek/3', 'normalizr.windows-zeek/3')
    current = ('normalizr.event/4', 'windows-zeek/4', 'normalizr.windows-zeek/4')
    if (profile not in (historical, current) or (profile == current and 'evidence' not in receipt)
            or receipt.get('output_format') != 'jsonl' or receipt.get('format') != 'windows_json'):
        raise UnsupportedFailure('normalization requires a supported nested JSON contract', context=context)
    for key in ('id', 'schema_sha256', 'implementation_sha256'):
        value = receipt.get(key)
        if not isinstance(value, str) or len(value) != 64 or any(c not in '0123456789abcdef' for c in value):
            raise IdentityFailure('invalid normalization identity digest', context=context)
    if receipt.get('source') != 'file:' + str(Path(source).resolve()):
        raise IdentityFailure('normalization receipt identifies another source', context=context)
    if (type(receipt.get('input_bytes')) is not int
            or receipt['input_bytes'] != Path(source).stat().st_size):
        raise CorruptionFailure('normalization input size mismatch', context=context)
    for key, path in [('input_sha256', source), ('output_sha256', output),
                      ('outcomes_sha256', Path(output).parent / 'outcomes.ndjson'),
                      ('layout_sha256', Path(output).parent / 'layout.json')]:
        if receipt.get(key) != digest(path):
            raise CorruptionFailure('normalization receipt digest mismatch', context=context)
    layout = json_response(bounded_bytes(Path(output).parent / 'layout.json'), context)
    if (not isinstance(layout, dict) or layout.get('format') != 'normalizr-artifact-layout/1'
            or layout.get('schema_id') != receipt['schema_id']
            or layout.get('schema_sha256') != receipt['schema_sha256']
            or layout.get('encoding') != 'jsonl'):
        raise CorruptionFailure('normalization layout disagrees with receipt', context=context)
    counts = [receipt.get(k) for k in ('records', 'accepted', 'rejected', 'unsupported')]
    if any(type(value) is not int or value < 0 for value in counts) or counts[0] != 4 or sum(counts[1:]) != 4:
        raise ProtocolFailure('normalization receipt counts do not balance', context=context)
    if require_all_accepted and counts != [4, 4, 0, 0]:
        if counts[2]:
            raise SchemaFailure('selected observations include rejected input', context=context)
        raise UnsupportedFailure('the four selected observations must all be accepted', context=context)
    evidence = compact_evidence(receipt, context)
    if evidence is not None:
        verify_raw_evidence(receipt, output, evidence, context)


def bounded_bytes(path):
    with Path(path).open('rb') as source:
        data = source.read(8 * 1024 * 1024 + 1)
    if len(data) > 8 * 1024 * 1024:
        raise ProtocolFailure('artifact exceeds finite fixture bound', context=FailureContext('normalization_artifact'))
    return data


def expand_compact_outcomes(records, payloads, identity, context):
    expanded = []
    accepted = 0
    common = {'ordinal', 'status', 'profile', 'issues'}
    for ordinal, record in enumerate(records):
        if not isinstance(record, dict) or record.get('status') not in ('accepted', 'rejected', 'unsupported'):
            raise ProtocolFailure('invalid compact normalization outcome', context=context)
        is_accepted = record['status'] == 'accepted'
        required = common | ({'payload_row', 'payload_sha256'} if is_accepted else {'fields'})
        if (not required <= set(record) <= required | {'schema_diagnostics'}
                or not isinstance(record['profile'], str) or not record['profile']
                or not isinstance(record['issues'], list)
                or any(not isinstance(issue, str) for issue in record['issues'])
                or not isinstance(record.get('schema_diagnostics', []), list)):
            raise ProtocolFailure('compact outcome fields do not match its status', context=context)
        if type(record['ordinal']) is not int or record['ordinal'] != ordinal:
            raise IdentityFailure('compact outcome ordinal mismatch', context=context)
        if is_accepted:
            if (type(record['payload_row']) is not int or record['payload_row'] != accepted
                    or accepted >= len(payloads)):
                raise IdentityFailure('compact payload reference is missing or out of order', context=context)
            fields = payloads[accepted]
            fingerprint = hashlib.sha256(canonical_json(fields).encode()).hexdigest()
            if record['payload_sha256'] != fingerprint:
                raise CorruptionFailure('compact payload fingerprint mismatch', context=context)
            accepted += 1
        else:
            fields = record['fields']
        if not isinstance(fields, dict):
            raise ProtocolFailure('normalization payload must be an object', context=context)
        expanded.append({key: value for key, value in record.items()
                         if key not in ('payload_row', 'payload_sha256')}
                        | {'occurrence': f'{identity}:{ordinal}', 'fields': fields})
    if accepted != len(payloads):
        raise CorruptionFailure('compact inventory leaves payload rows unreferenced', context=context)
    return expanded


def read_artifacts(directory, receipt):
    context = FailureContext('normalization_artifact', object_ref=str(directory))
    directory = Path(directory)
    records = [json_response(line, context) for line in bounded_bytes(directory / 'outcomes.ndjson').splitlines()]
    payloads = [json_response(line, context) for line in bounded_bytes(directory / 'events.ndjson').splitlines()]
    if len(records) != receipt['records']:
        raise CorruptionFailure('outcome count disagrees with receipt', context=context)
    evidence = compact_evidence(receipt, context)
    if evidence is not None:
        records = expand_compact_outcomes(records, payloads, receipt['id'], context)
    accepted = []
    for ordinal, record in enumerate(records):
        if (not isinstance(record, dict) or type(record.get('ordinal')) is not int
                or record['ordinal'] != ordinal or record.get('occurrence') != f"{receipt['id']}:{ordinal}"):
            raise IdentityFailure('normalization occurrence order mismatch', context=context)
        if record.get('status') == 'accepted':
            accepted.append(record.get('fields'))
    # Compact expansion binds every accepted fields object directly to its
    # sequential, hash-verified payload. Expanded journals decode two independent
    # representations and still require this equality check.
    if evidence is None and canonical_json(payloads) != canonical_json(accepted):
        raise CorruptionFailure('accepted payloads disagree with ordered outcomes', context=context)
    rows, counts = project(records)
    if counts != {key: receipt[key] for key in ('accepted', 'rejected', 'unsupported')}:
        raise CorruptionFailure('normalized outcomes disagree with receipt counts', context=context)
    return rows, records, counts


def fixture_windows_json(event):
    """Explicit adapter for the pinned XML excerpt, not an EVTX decoder claim."""
    context = FailureContext('fixture_adapter')
    def name(node):
        if not node.tag.startswith('{' + NAMESPACE + '}'):
            raise SchemaFailure('unexpected fixture XML namespace', context=context)
        return node.tag.split('}', 1)[1]
    def leaf(node):
        if len(node):
            raise SchemaFailure('unexpected nested fixture leaf', context=context)
        text = node.text or ''
        if node.attrib:
            value = {'#attributes': dict(node.attrib)}
            if text or name(node) == 'Data':
                value['#text'] = text
            return value
        return text
    if name(event) != 'Event':
        raise SchemaFailure('expected fixture Event', context=context)
    sections = {}
    for section in event:
        section_name = name(section)
        if section_name in sections or section_name not in ('System', 'EventData'):
            raise SchemaFailure('duplicate or unsupported fixture section', context=context)
        if section_name == 'System':
            nodes = {}
            for node in section:
                key = name(node)
                if key in nodes:
                    raise SchemaFailure('duplicate fixture System field', context=context)
                nodes[key] = leaf(node)
            sections[section_name] = nodes
        else:
            if any(name(node) != 'Data' for node in section):
                raise SchemaFailure('unsupported fixture EventData child', context=context)
            sections[section_name] = {'Data': [leaf(node) for node in section]}
    try:
        record_id = int(sections['System']['EventRecordID'])
        stamp = sections['System']['TimeCreated']['#attributes']['SystemTime']
    except (KeyError, TypeError, ValueError) as error:
        raise SchemaFailure('fixture transport metadata is missing', context=context, cause=error) from error
    if not 0 <= record_id <= 2**64 - 1:
        raise SchemaFailure('fixture record ID outside unsigned range', context=context)
    return {'_evtx': {'record_id': record_id, 'timestamp': stamp, 'data': {'Event': sections}}}


def normalize(binary, scenario, directory, base, offsets=OFFSETS, audit=None):
    context = FailureContext('normalization_input', object_ref=str(directory), operation=Operation.READ)
    try:
        return _normalize(binary, scenario, directory, base, offsets, audit)
    except (ET.ParseError, json.JSONDecodeError) as error:
        raise SchemaFailure(context, cause=error) from error
    except BaseException as error:
        if isinstance(error, PipelineFailure):
            raise
        raise from_exception(error, context) from error


def _normalize(binary, scenario, directory, base, offsets, audit):
    context = FailureContext('normalization', object_ref=str(directory),
                             attempt_id='n0', operation=Operation.WRITE)
    if len(offsets) != 4 or any(type(value) is not int or value < 0 for value in offsets):
        raise SchemaFailure('fixture offsets require four nonnegative integer seconds', context=context)
    directory = Path(directory)
    source = FIXTURES / 'public-sysmon.xml'
    provenance = json.loads((FIXTURES / 'provenance.json').read_text())
    if digest(source) != provenance['excerpt_sha256']:
        raise CorruptionFailure('public fixture digest mismatch', context=context)
    templates = list(ET.parse(source).getroot())
    ET.register_namespace('', NAMESPACE)
    events, records_json, derivation = [], [], []
    for index, source_index in enumerate(scenario.source_indices):
        event = copy.deepcopy(templates[source_index])
        clock = event.find(f'{{{NAMESPACE}}}System/{{{NAMESPACE}}}TimeCreated')
        original = clock.attrib['SystemTime']
        clock.attrib['SystemTime'] = datetime.fromtimestamp(base+offsets[index], timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        events.append(ET.tostring(event, encoding='unicode'))
        records_json.append(fixture_windows_json(event))
        derivation.append({'label': f'e{index}', 'template': source_index,
                           'original_timestamp': original, 'timestamp': base+offsets[index]})
    derived = directory / 'derived.xml'
    derived.write_text('<Events>\n'+'\n'.join(events)+'\n</Events>\n')
    (directory / 'derivation.json').write_text(json.dumps(derivation, indent=2)+'\n')
    adapted = directory / 'derived.windows.jsonl'
    adapted.write_text(''.join(json.dumps(record, ensure_ascii=False) + '\n' for record in records_json))
    (directory / 'adapter.json').write_text(json.dumps({
        'schema': 'pipeline-public-xml-adapter/1', 'source_sha256': digest(derived),
        'output_sha256': digest(adapted), 'records': len(records_json),
        'transport_metadata': 'fixture record ID from EventRecordID; header timestamp from derived SystemTime',
        'scope': 'pinned public XML excerpt only; no binary EVTX decoder qualification'}, indent=2) + '\n')
    if audit is not None:
        audit.source(adapted)
        context = audit.begin('normalization', None, 'n0')
    try:
        output_dir = directory / 'normalized'
        stdout = command([binary, 'normalize', '--input', adapted, '--output', output_dir,
                          '--format', 'windows-json', '--output-format', 'jsonl'], directory / 'normalize', context=context)
        receipt = json_response(stdout, context)
        identity = receipt.get('id', '') if isinstance(receipt, dict) else ''
        if not isinstance(identity, str) or len(identity) != 64 or any(c not in '0123456789abcdef' for c in identity):
            raise IdentityFailure('invalid normalization object identity', context=context)
        obj = output_dir / identity
        command([binary, 'verify', '--object', obj], directory / 'verify', context=context)
        verify_receipt(receipt, adapted, obj / 'events.ndjson', require_all_accepted=False)
        if json_response((obj / 'receipt.json').read_text(), context) != receipt:
            raise CorruptionFailure('stored and emitted receipts disagree', context=context)
        rows, records, counts = read_artifacts(obj, receipt)
        if audit is not None:
            audit.normalized(rows, records=records)
        verify_receipt(receipt, adapted, obj / 'events.ndjson')
        (directory / 'projection.ndjson').write_text(''.join(json.dumps(row)+'\n' for row in rows))
        return rows
    except BaseException as error:
        failure = from_exception(error, context)
        if audit is not None:
            audit.failed('normalization', None, 'n0', failure)
        if failure is error:
            raise
        raise failure from error
