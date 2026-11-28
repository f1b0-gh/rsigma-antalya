"""Pinned SigmaHQ source inventory, request evidence and exact finding comparison."""
import hashlib
import json
import tarfile
from collections import Counter
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
COMMIT = 'ddf1d4f87fd283513ac1dbf7e178c8a4064047df'
ARCHIVE = '2e4333dffb74f4f4618655842f5b9c96fa01c29da042a0710e68b40a253ed1f2'
EXCLUDED = 'unsupported/web/web_multiple_susp_resp_codes_single_source.yml'
SUPPLEMENTAL = 'rules/web/webserver_generic/web_xss_in_access_logs.yml'


def read_json(path):
    return json.loads(path.read_bytes())


def digest(data):
    return hashlib.sha256(data).hexdigest()


def file_digest(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def logical_digest(value):
    return digest(json.dumps(value, sort_keys=True, separators=(',', ':'),
                             ensure_ascii=False).encode())


def check_inventory(inventory):
    rules = inventory['rules']
    paths = [entry['path'] for entry in rules]
    ids = [entry['id'] for entry in rules]
    if len(set(paths)) != len(paths) or len(set(ids)) != len(ids):
        raise ValueError('duplicate path or rule identity')
    roles = [entry['selection'] for entry in rules]
    if (inventory['commit'] != COMMIT or inventory['archive_sha256'] != ARCHIVE
            or roles != ['reference'] * 85 + ['supplemental', 'upstream_unsupported']
            or paths != sorted(paths) or paths[-2:] != [SUPPLEMENTAL, EXCLUDED]):
        raise ValueError('unexpected corpus inventory, selection, order or source pin')


def check_rule(entry, data):
    if digest(data) != entry['sha256']:
        raise ValueError(f"rule digest differs for {entry['path']}")
    rule = yaml.safe_load(data)
    if (rule.get('id') != entry['id'] or rule['logsource'].get('category') != 'webserver'
            or rule.get('status') != entry['status'] or rule.get('title') != entry['title']):
        raise ValueError(f"rule identity differs for {entry['path']}")


def stage(archive_path, inventory, directory):
    """Read pinned members directly. No upstream files are installed or rewritten."""
    check_inventory(inventory)
    if file_digest(archive_path) != ARCHIVE:
        raise ValueError('archive digest differs')
    rules = inventory['rules']
    paths = {name: directory / (name + '.yml') for name in
             ('reference', 'supplemental', 'upstream_unsupported', 'selected')}
    prefix = f'SigmaHQ-sigma-{COMMIT[:7]}/'
    members = {prefix + r['path']: r for r in rules}
    seen = set()
    with tarfile.open(archive_path, 'r:gz') as tar, paths['reference'].open('xb') as out:
        if tar.pax_headers.get('comment') != COMMIT:
            raise ValueError('archive commit differs')
        for member in tar:
            entry = members.get(member.name)
            if entry is None:
                continue
            if member.name in seen or not member.isfile():
                raise ValueError(f'duplicate or non-regular archive rule {member.name}')
            seen.add(member.name)
            with tar.extractfile(member) as source:
                data = source.read()
            check_rule(entry, data)
            if entry['selection'] == 'reference':
                out.write(b'---\n' + data + b'\n')
            else:
                paths[entry['selection']].write_bytes(data)
    if seen != members.keys():
        raise ValueError(f'missing archive rules: {members.keys() - seen}')
    paths['selected'].write_bytes(paths['reference'].read_bytes() + b'---\n'
                                  + paths['supplemental'].read_bytes())
    return paths


def requests(events, oracle, rules):
    allowed = {r['id'] for r in rules if r['selection'] != 'upstream_unsupported'}
    records = {}
    witnessed = set()
    negatives = 0
    for wire, line in zip(events.read_bytes().splitlines(), oracle.read_bytes().splitlines(),
                          strict=True):
        row = json.loads(line)
        occurrence = row['occurrence']
        ids = row['expected']
        if (not occurrence or occurrence in records or not isinstance(ids, list)
                or len(ids) != len(set(ids)) or set(ids) - allowed
                or row['input_sha256'] != digest(wire)):
            raise ValueError(f'invalid event/oracle identity at {occurrence}')
        records[occurrence] = (wire.decode(), row)
        witnessed.update(ids)
        negatives += not ids
    if witnessed != allowed or not negatives:
        raise ValueError('oracle requires a positive per admitted rule and negative occurrences')
    return records


def compare(expected, actual):
    want, got = Counter(expected), Counter(actual)
    if want != got:
        raise ValueError(f'finding mismatch: missing={dict(want - got)} extra={dict(got - want)}')
