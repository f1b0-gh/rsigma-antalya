#!/usr/bin/env python3
"""Qualify the consumer against real mixed Normalizr v3 outcomes."""
import argparse
import copy
import json
from pathlib import Path
import xml.etree.ElementTree as ET

from contract import ContractError
from failures import (FailureContext, ProtocolFailure, SchemaFailure,
                      UnsupportedFailure, from_exception)
from normalization import (FIXTURES, NAMESPACE, bounded_bytes, digest,
                           fixture_windows_json, read_artifacts, verify_receipt)
from runtime import command, json_response


def require(condition, message):
    if not condition:
        raise ProtocolFailure(message, context=FailureContext('normalization_comparison'))


def seed():
    source = FIXTURES / 'public-sysmon.xml'
    provenance = json_response((FIXTURES / 'provenance.json').read_bytes(),
                               FailureContext('fixture_provenance'))
    require(digest(source) == provenance['excerpt_sha256'], 'public fixture digest mismatch')
    event = list(ET.parse(source).getroot())[2]
    event.find(f'{{{NAMESPACE}}}System/{{{NAMESPACE}}}TimeCreated').set(
        'SystemTime', '2026-11-25T10:00:00Z')
    return fixture_windows_json(event)


def produce(binary, directory, inputs):
    directory.mkdir()
    source = directory / 'input.windows.jsonl'
    source.write_text(''.join(json.dumps(event) + '\n' for event in inputs))
    context = FailureContext('normalization_live', object_ref=str(source))
    receipt = json_response(command([
        binary, 'normalize', '--input', source, '--output', directory / 'objects',
        '--format', 'windows-json', '--output-format', 'jsonl'],
        directory / 'normalize', context=context), context)
    identity = receipt.get('id') if isinstance(receipt, dict) else None
    require(isinstance(identity, str) and len(identity) == 64
            and all(c in '0123456789abcdef' for c in identity), 'invalid object identity')
    obj = directory / 'objects' / identity
    command([binary, 'verify', '--object', obj], directory / 'verify', context=context)
    verify_receipt(receipt, source, obj / 'events.ndjson', require_all_accepted=False)
    require(json_response(bounded_bytes(obj / 'receipt.json'), context) == receipt,
            'stored and emitted receipt disagree')
    return source, obj, receipt


def qualify(binary, output, report):
    original = seed()
    rejected = copy.deepcopy(original)
    del rejected['_evtx']['data']['Event']['System']['Computer']
    unsupported = copy.deepcopy(original)
    unsupported['_evtx']['data']['Event']['System']['EventID'] = '65535'
    for name, inputs, statuses, refusal in [
        ('mixed', [original, rejected, unsupported, original],
         ['accepted', 'rejected', 'unsupported', 'accepted'], SchemaFailure),
        ('unsupported', [unsupported] * 4, ['unsupported'] * 4, UnsupportedFailure),
    ]:
        source, obj, receipt = produce(binary, output / name, inputs)
        rows, outcomes, counts = read_artifacts(obj, receipt)
        require([record['status'] for record in outcomes] == statuses, 'unexpected outcomes')
        expected = [f"{receipt['id']}:{i}" for i, status in enumerate(statuses) if status == 'accepted']
        require([row['event_id'] for row in rows] == expected, 'accepted occurrence identity changed')
        if name == 'mixed':
            require(outcomes[0]['fields'] == outcomes[3]['fields'], 'duplicate source payload changed')
            require(rows[0]['ecspect']['target']['sysmon_process_access']['target_executable']
                    == 'C:/Windows/System32/lsass.exe', 'canonical Windows path changed')
            require(rows[0]['event_id'] != rows[1]['event_id'], 'distinct occurrences collapsed')
        try:
            verify_receipt(receipt, source, obj / 'events.ndjson')
        except refusal as error:
            report['cases'].append({'name': name, 'matched': True, 'counts': counts,
                                    'expected_refusal': error.to_record().to_dict()})
        else:
            require(False, 'all-accepted profile admitted nonaccepted outcomes')

    fractional = copy.deepcopy(original)
    stamp = '2026-11-25T10:00:00.123456789Z'
    fractional['_evtx']['timestamp'] = stamp
    fractional['_evtx']['data']['Event']['System']['TimeCreated']['#attributes']['SystemTime'] = stamp
    source, obj, receipt = produce(binary, output / 'fractional-clock', [fractional] * 4)
    verify_receipt(receipt, source, obj / 'events.ndjson')
    payload = json_response(bounded_bytes(obj / 'events.ndjson').splitlines()[0],
                            FailureContext('fractional_clock'))
    require(payload['@timestamp'] == stamp, 'normalization lost clock precision')
    try:
        read_artifacts(obj, receipt)
    except ContractError as error:
        report['cases'].append({'name': 'fractional-clock', 'matched': True,
                                'expected_refusal': error.to_record().to_dict()})
    else:
        require(False, 'whole-second comparison profile rounded fractional clock')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--normalizr', type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument('--output', type=lambda value: Path(value).resolve(), required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    report = {'schema': 'pipeline-normalization-boundaries/1', 'status': 'running', 'cases': [],
              'normalizr': {'path': str(args.normalizr), 'sha256': digest(args.normalizr)}}
    try:
        qualify(args.normalizr, args.output, report)
        report.update(status='passed', expected_refusals=3)
    except BaseException as error:
        report.update(status='failed', error=from_exception(
            error, FailureContext('normalization_boundaries')).to_record().to_dict())
        raise
    finally:
        (args.output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print('3 normalization boundary cases passed; 3 expected typed refusals')


if __name__ == '__main__':
    main()
