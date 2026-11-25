"""Derive public event clocks and verify the actual normalizer's receipts."""
import copy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET
from contract import project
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


def verify_receipt(receipt, source, output, require_all_accepted=True):
    context = FailureContext('normalization_receipt', object_ref=str(source))
    if not isinstance(receipt, dict):
        raise ProtocolFailure('receipt must be an object', context=context)
    if (receipt.get('contract'), receipt.get('mapping')) != ('normalizr.event/2', 'windows-zeek/2'):
        raise UnsupportedFailure('normalization requires the version 2 path contract', context=context)
    if receipt.get('input_sha256') != digest(source) or receipt.get('output_sha256') != digest(output):
        raise CorruptionFailure('normalization receipt digest mismatch', context=context)
    counts = [receipt.get(k) for k in ('records', 'accepted', 'rejected', 'unsupported')]
    if any(type(value) is not int or value < 0 for value in counts) or counts[0] != 4 or sum(counts[1:]) != 4:
        raise ProtocolFailure('normalization receipt counts do not balance', context=context)
    if require_all_accepted and counts != [4, 4, 0, 0]:
        if counts[2]:
            raise SchemaFailure('selected observations include rejected input', context=context)
        raise UnsupportedFailure('the four selected observations must all be accepted', context=context)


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
    events, derivation = [], []
    for index, source_index in enumerate(scenario.source_indices):
        event = copy.deepcopy(templates[source_index])
        clock = event.find(f'{{{NAMESPACE}}}System/{{{NAMESPACE}}}TimeCreated')
        original = clock.attrib['SystemTime']
        clock.attrib['SystemTime'] = datetime.fromtimestamp(base+offsets[index], timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        events.append(ET.tostring(event, encoding='unicode'))
        derivation.append({'label': f'e{index}', 'template': source_index,
                           'original_timestamp': original, 'timestamp': base+offsets[index]})
    derived = directory / 'derived.xml'
    derived.write_text('<Events>\n'+'\n'.join(events)+'\n</Events>\n')
    (directory / 'derivation.json').write_text(json.dumps(derivation, indent=2)+'\n')
    if audit is not None:
        audit.source(derived)
        context = audit.begin('normalization', None, 'n0')
    try:
        output_dir = directory / 'normalized'
        stdout = command([binary, 'normalize', '--input', derived, '--output', output_dir,
                          '--format', 'windows-xml'], directory / 'normalize', context=context)
        receipt = json_response(stdout, context)
        identity = receipt.get('id', '') if isinstance(receipt, dict) else ''
        if not isinstance(identity, str) or len(identity) != 64 or any(c not in '0123456789abcdef' for c in identity):
            raise IdentityFailure('invalid normalization object identity', context=context)
        obj = output_dir / identity
        command([binary, 'verify', '--object', obj], directory / 'verify', context=context)
        verify_receipt(receipt, derived, obj / 'events.ndjson', require_all_accepted=False)
        if json_response((obj / 'receipt.json').read_text(), context) != receipt:
            raise CorruptionFailure('stored and emitted receipts disagree', context=context)
        records = [json_response(line, context) for line in (obj / 'events.ndjson').read_text().splitlines()]
        rows, counts = project(records)
        if counts != {key: receipt[key] for key in ('accepted', 'rejected', 'unsupported')}:
            raise CorruptionFailure('normalized rows disagree with receipt counts', context=context)
        if audit is not None:
            audit.normalized(rows, records=records)
        verify_receipt(receipt, derived, obj / 'events.ndjson')
        (directory / 'projection.ndjson').write_text(''.join(json.dumps(row)+'\n' for row in rows))
        return rows
    except BaseException as error:
        failure = from_exception(error, context)
        if audit is not None:
            audit.failed('normalization', None, 'n0', failure)
        if failure is error:
            raise
        raise failure from error
