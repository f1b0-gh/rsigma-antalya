#!/usr/bin/env python3
"""Deterministic synthetic replacements; no claim of original-dataset equivalence."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil

VERSION = 'synthetic-historical-v1'
HOT_FIELDS = ('host.name', 'event.category', 'linux.file', 'linux.syscall.name',
              'process.name', 'process.command_line')
SUDO_RULE = '''title: Synthetic sudoers edit
id: 21000000-0000-0000-0000-000000000001
status: test
logsource:
  category: file_event
  product: linux
detection:
  syscall:
    linux.syscall.name: [openat, open, renameat, renameat2]
  file:
    linux.file|startswith: /etc/sudoers
  command:
    process.command_line: /etc/sudoers
  filter_process:
    process.name: [dpkg, sudo, yum, cat, visudo]
  filter_command:
    process.command_line: ['chown root:root /etc/sudoers', '/usr/bin/editor -- /etc/sudoers.tmp']
  condition: syscall and (file or command) and not 1 of filter_*
level: high
'''


def sudo_event(ordinal):
    """Explicit witness classes: 21 positive, 17 null, 63 independent negatives."""
    index = ordinal % 101
    repetition = ordinal // 101
    event = {'event.id': f'sudo-{ordinal:09}', '@timestamp': '2026-11-24T12:00:00Z',
             'host.name': 'db02-prod' if index % 2 else 'web01-prod', 'event.category': 'file',
             'event.outcome': '' if index == 100 else 'success', 'linux.syscall.name': 'openat',
             'linux.file': f'/etc/sudoers.d/test-{repetition}',
             'process.name': 'editor', 'process.command_line': f'edit file #{ordinal}'}
    # Expectations follow explicit fixture classes, never converter-generated SQL.
    expected = index < 21
    if 21 <= index < 38:
        event['linux.file'] = None
    elif 38 <= index < 59:
        event['process.name'] = ['dpkg', 'sudo', 'yum', 'cat', 'visudo'][index % 5]
    elif 59 <= index < 80:
        event['linux.syscall.name'] = 'read'
    elif index >= 80:
        event['linux.file'] = f'/var/log/ordinary-{repetition}'
    if index == 20:
        event['linux.file'] = '/ETC/SUDOERS.d/MixedCase'
    return event, expected


def attack_events():
    """42 synthetic attacks, 3 legitimate controls, 6,000 background requests."""
    for index in range(6045):
        if index < 42:
            rules = [index % 24]
            if index < 35:
                rules.append(0 if index == 34 else (index + 7) % 24)
        elif index < 45:
            rules = []
        else:
            rules = [23] if (index - 45) % 500 == 0 else []
        event = {'event.id': f'web-{index:05}', '@timestamp': '2026-11-24T12:00:00Z',
                 'url.original': '/query/' + '/'.join(f'attack-{rule:02}' for rule in rules) + '/',
                 'source.ip': '192.0.2.1' if index < 21 else '192.0.2.2', 'user_agent.original': 'curl/fixture' if index % 20 == 0 else 'Mozilla/fixture'}
        yield event, rules


def write(output, rows):
    if rows < 101:
        raise ValueError('At least 101 rows are required for the base witness classes')
    output.parent.mkdir(parents=True, exist_ok=True)
    estimated = rows * 650
    if shutil.disk_usage(output.parent).free < estimated + 1024**3:
        raise OSError(f'Insufficient disk for conservative {estimated} byte input/oracle estimate plus 1 GiB reserve')
    output.mkdir(parents=True, exist_ok=False)
    digest = hashlib.sha256()
    positives = nulls = empty = 0
    with (output / 'sudo.ndjson').open('wb') as events, (output / 'sudo.expected.ndjson').open('w') as oracle:
        for ordinal in range(rows):
            event, expected = sudo_event(ordinal)
            line = (json.dumps(event, separators=(',', ':')) + '\n').encode()
            events.write(line)
            digest.update(line)
            if expected:
                oracle.write(json.dumps({'event_id': event['event.id'], 'rule_id': '21000000-0000-0000-0000-000000000001'}) + '\n')
                positives += 1
            nulls += event['linux.file'] is None
            empty += event['event.outcome'] == ''
    (output / 'sudo.yml').write_text(SUDO_RULE)
    attack_rules = []
    for rule in range(24):
        attack_rules.append(f'''title: Synthetic web indicator {rule:02}
id: 24000000-0000-0000-0000-{rule:012}
status: test
logsource:
  category: webserver
detection:
  selection:
    url.original|contains: '/attack-{rule:02}/'
  condition: selection
level: high
''')
    attack_rules.append('''title: Synthetic web burst
id: 25000000-0000-0000-0000-000000000001
status: test
correlation:
  type: event_count
  rules: ['24000000-0000-0000-0000-000000000000']
  group-by: [source.ip]
  timespan: 5m
  condition:
    gte: 2
level: high
''')
    (output / 'web.yml').write_text('---\n'.join(attack_rules))
    with (output / 'web.ndjson').open('w') as events, (output / 'web.expected.ndjson').open('w') as oracle:
        for event, rules in attack_events():
            events.write(json.dumps(event) + '\n')
            for rule in rules:
                oracle.write(json.dumps({'event_id': event['event.id'], 'rule_id': f'24000000-0000-0000-0000-{rule:012}'}) + '\n')
    manifest = {'version': VERSION, 'classification': 'synthetic recreation',
                'seed': 0, 'sudo': {'rows': rows, 'matches': positives, 'null_files': nulls,
                                   'empty_outcomes': empty, 'sha256': digest.hexdigest()},
                'web': {'attack_requests': 42, 'legitimate_requests': 3, 'background_requests': 6000,
                        'attack_detections': 77, 'distinct_attack_rules': 24, 'background_detections': 12, 'correlations_per_mode': 2,
                        'correlation_groups': ['192.0.2.1', '192.0.2.2']},
                'limits': ['Synthetic indicators are not the missing 85 SigmaHQ rules or production normalization.',
                           'Historical text says 42 requests but lists 42 attacks plus 3 legitimate; represented separately.',
                           'Generation timing is not engine matching or ingestion-to-SIEM latency.']}
    for filename in ['sudo.yml', 'sudo.expected.ndjson', 'web.yml', 'web.ndjson', 'web.expected.ndjson']:
        with (output / filename).open('rb') as source:
            manifest.setdefault('files_sha256', {})[filename] = hashlib.file_digest(source, 'sha256').hexdigest()
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=101, help='101, 4000000 or 50000000; streamed with bounded memory')
    args = parser.parse_args()
    print(json.dumps(write(args.output, args.rows)))
