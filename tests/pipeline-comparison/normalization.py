"""Derive public event clocks and verify the actual normalizer's receipts."""
import copy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET
from contract import project
from runtime import CampaignError, command
from scenarios import OFFSETS

FIXTURES = Path(__file__).parent / 'fixtures'
NAMESPACE = 'http://schemas.microsoft.com/win/2004/08/events/event'


def digest(path):
    hasher = hashlib.sha256()
    with Path(path).open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            hasher.update(block)
    return hasher.hexdigest()


def verify_receipt(receipt, source, output):
    if (receipt.get('contract'), receipt.get('mapping')) != ('normalizr.event/2', 'windows-zeek/2'):
        raise CampaignError('normalization requires the version 2 path contract')
    if receipt.get('input_sha256') != digest(source) or receipt.get('output_sha256') != digest(output):
        raise CampaignError('normalization receipt digest mismatch')
    if [receipt.get(k) for k in ('records', 'accepted', 'rejected', 'unsupported')] != [4, 4, 0, 0]:
        raise CampaignError('the four selected observations must all be accepted')


def normalize(binary, scenario, directory, base):
    directory = Path(directory)
    source = FIXTURES / 'public-sysmon.xml'
    provenance = json.loads((FIXTURES / 'provenance.json').read_text())
    if digest(source) != provenance['excerpt_sha256']:
        raise CampaignError('public fixture digest mismatch')
    templates = list(ET.parse(source).getroot())
    ET.register_namespace('', NAMESPACE)
    events, derivation = [], []
    for index, source_index in enumerate(scenario.source_indices):
        event = copy.deepcopy(templates[source_index])
        clock = event.find(f'{{{NAMESPACE}}}System/{{{NAMESPACE}}}TimeCreated')
        original = clock.attrib['SystemTime']
        clock.attrib['SystemTime'] = datetime.fromtimestamp(base+OFFSETS[index], timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        events.append(ET.tostring(event, encoding='unicode'))
        derivation.append({'label': f'e{index}', 'template': source_index,
                           'original_timestamp': original, 'timestamp': base+OFFSETS[index]})
    derived = directory / 'derived.xml'
    derived.write_text('<Events>\n'+'\n'.join(events)+'\n</Events>\n')
    (directory / 'derivation.json').write_text(json.dumps(derivation, indent=2)+'\n')
    output_dir = directory / 'normalized'
    stdout = command([binary, 'normalize', '--input', derived, '--output', output_dir,
                      '--format', 'windows-xml'], directory / 'normalize')
    receipt = json.loads(stdout)
    identity = receipt.get('id', '')
    if len(identity) != 64 or any(c not in '0123456789abcdef' for c in identity):
        raise CampaignError('invalid normalization object identity')
    obj = output_dir / identity
    command([binary, 'verify', '--object', obj], directory / 'verify')
    verify_receipt(receipt, derived, obj / 'events.ndjson')
    if json.loads((obj / 'receipt.json').read_text()) != receipt:
        raise CampaignError('stored and emitted receipts disagree')
    rows, counts = project(json.loads(line) for line in (obj / 'events.ndjson').read_text().splitlines())
    if counts != {'accepted': 4, 'rejected': 0, 'unsupported': 0}:
        raise CampaignError('normalized rows disagree with receipt counts')
    (directory / 'projection.ndjson').write_text(''.join(json.dumps(row)+'\n' for row in rows))
    return rows
