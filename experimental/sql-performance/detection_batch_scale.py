"""Fixed-catalog oracles: grouping changes physical scans, never logical work."""
import json
import re
import uuid
from iceberg_runner import BASE_MICROS
from run_iceberg_access import expected_rows

SIZES = (1, 2, 4, 8, 16, 32, 64)


def rule_ids():
    return [str(uuid.UUID(int=i + 1)) for i in range(64)]


def selector(kind, index):
    if index < 2:
        return 'E', 'match'
    if index == 2:
        return 'E', 'absent'
    if kind == 'literal':
        return 'wide|contains', f'{index:02X}'
    if kind == 'regex':
        return 'payload|re', '(?i)^[a-f0-9]{8,20}' + f'{index:02x}'
    if kind == 'dense':
        return 'E|contains', 't'  # Both "match" and "other", deliberately dense.
    raise ValueError('Unknown predicate family')


def cases(kind, window, sizes):
    if not sizes or len(set(sizes)) != len(sizes) or any(size not in SIZES for size in sizes):
        raise ValueError('Unsupported group sizes')
    documents = []
    for index, rule in enumerate(rule_ids()):
        field, value = selector(kind, index)
        documents.append(f'title: scale {index}\nid: {rule}\nlogsource: {{category: test}}\n'
                         f'detection: {{s: {{{field}: {json.dumps(value)}}}, condition: s}}\n')
    result = []
    for size in sizes:
        # The individual reference uses one export of all 64 independent drafts.
        width = 64 if size == 1 else size
        for start in range(0, 64, width):
            result.append({'name': f'{size}-{start}', 'yaml': '---\n'.join(documents[start:start+width]),
                           'from': BASE_MICROS, 'to': BASE_MICROS+window*1_000_000,
                           'history': 0, 'batch': size != 1})
    return result


def oracle(kind, window):
    rows = expected_rows(range(window))
    result = []
    for index, rule in enumerate(rule_ids()):
        field, value = selector(kind, index)
        for row in rows:
            if field == 'E':
                match = row['E'].lower() == value.lower()
            elif field.endswith('|contains'):
                match = value.lower() in row[field.partition('|')[0]].lower()
            else:
                match = re.search(value, row['payload']) is not None
            if match:
                result.append((rule, row))
    return sorted(result, key=lambda item: (item[0], item[1]['id']))


def dispatched(rows, members):
    if not members or len(set(members)) != len(members):
        raise ValueError('Invalid batch membership')
    result = []
    for row in rows:
        ordinal = row.get('__rsigma_batch_rule')
        if type(ordinal) is not int or not 0 <= ordinal < len(members):
            raise ValueError('Invalid batch result ordinal')
        # Keep provenance outside the payload, including any physical rule_id field.
        result.append((members[ordinal], {k: v for k, v in row.items() if k != '__rsigma_batch_rule'}))
    return result
