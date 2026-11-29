#!/usr/bin/env python3
"""Stream scalable events for the supplied 300-rule SQL corpus with Python oracles."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import shutil

ROOT = Path(__file__).resolve().parents[2]
FIELDS = ('event.action.idx', 'host.name.idx', 'rule.name.idx', 'site.full_name.idx')


def terms(expression):
    parsed = []
    for term in expression.split(' AND '):
        equality = re.fullmatch(r"`([^`]+)` (!=|=) '([^']*)'", term)
        function = re.fullmatch(r"(position|startsWith|endsWith|match)\(`([^`]+)`, '([^']*)'\)( > 0)?", term)
        if equality:
            field, operation, value = equality.groups()
        elif function:
            operation, field, value, suffix = function.groups()
            if (operation == 'position') != bool(suffix):
                raise ValueError(term)
        else:
            raise ValueError(f'Unsupported fixture grammar: {term}')
        if field not in FIELDS:
            raise ValueError(field)
        parsed.append((operation, field, value))
    return parsed


def matches(row, predicate):
    for operation, field, value in predicate:
        actual = row[field]
        if actual is None:
            return False
        ok = {'=': lambda: actual == value, '!=': lambda: actual != value,
              'position': lambda: value in actual, 'startsWith': lambda: actual.startswith(value),
              'endsWith': lambda: actual.endswith(value), 'match': lambda: re.search(value, actual) is not None}[operation]()
        if not ok:
            return False
    return True


def templates(rules):
    result = []
    for identity, predicate in rules.items():
        row = dict.fromkeys(FIELDS, 'zzzz')
        seen = set()
        for operation, field, value in predicate:
            if field in seen:
                raise ValueError('Witness generator requires one atom per field')
            seen.add(field)
            if operation == 'match':
                if not value.startswith('.*') or not value.endswith('.*'):
                    raise ValueError('Witness generator requires contains-style fixture regex')
                value = 'zz' + value[2:-2].replace('.', 'X') + 'zz'
            elif operation == '!=':
                value = 'zzzz' if value != 'zzzz' else 'yyyy'
            elif operation == 'position':
                value = 'zz' + value + 'zz'
            elif operation == 'startsWith':
                value += 'zz'
            elif operation == 'endsWith':
                value = 'zz' + value
            row[field] = value
        if not matches(row, predicate):
            raise AssertionError(f'Invalid witness for {identity}')
        result.append(row)
    result += [dict.fromkeys(FIELDS, None), dict.fromkeys(FIELDS, ''), dict.fromkeys(FIELDS, 'zzzz')]
    return result


def generate(output, rows):
    if rows < 303:
        raise ValueError('303 rows required to cover all witnesses and null/empty/negative controls')
    source = ROOT / 'scripts/clickhouse-corpus/corpus.json'
    corpus = json.loads(source.read_text())
    rules = {identity: terms(expression) for identity, expression in corpus['rules'].items()}
    patterns = templates(rules)
    oracle = [[identity for identity, predicate in rules.items() if matches(row, predicate)] for row in patterns]
    output.parent.mkdir(parents=True, exist_ok=True)
    estimated = rows * 450
    if shutil.disk_usage(output.parent).free < estimated + 1024**3:
        raise OSError(f'Insufficient free disk for conservative {estimated} byte input estimate plus 1 GiB reserve')
    output.mkdir(exist_ok=False)
    digest = hashlib.sha256()
    counts = Counter()
    with (output / 'events.ndjson').open('wb') as destination:
        for index in range(rows):
            pattern = index % len(patterns)
            row = dict(patterns[pattern], tenant='tenant-a', **{'event.id': f'corpus-{index:010}',
                       'event.kind': 'alert', '@timestamp': '2026-11-24 12:05:00.000000',
                       'ingest_ts': '2026-11-24 12:05:00.000000'})
            data = (json.dumps(row, separators=(',', ':')) + '\n').encode()
            destination.write(data)
            digest.update(data)
    # Count analytically over the finite template oracle; no 4M x 300 Python predicate loop.
    cycles, remainder = divmod(rows, len(patterns))
    for index, identities in enumerate(oracle):
        for identity in identities:
            counts[identity] += cycles + int(index < remainder)
    manifest = {'classification': 'synthetic recreation', 'version': 1, 'seed': 0, 'rows': rows,
                'sha256': digest.hexdigest(), 'source_sha256': hashlib.sha256(source.read_bytes()).hexdigest(),
                'streaming_rules': 263, 'scheduled_rules': 37,
                'expected_matches_by_rule': dict(sorted(counts.items())), 'expected_total_matches': sum(counts.values()),
                'oracle': {'occurrence_id': 'corpus-{ordinal:010}', 'template_index': 'ordinal % 303',
                           'template_rule_ids': oracle},
                'limits': ['Repeated finite vocabulary; not original production events or production compression.',
                           'Generation is not query throughput; full original benchmark claims are not inherited.']}
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=4000000)
    args = parser.parse_args()
    report = generate(args.output, args.rows)
    print(json.dumps({key: value for key, value in report.items() if key != 'oracle'}))
