"""Closed input domain and independent finite value/occurrence oracle."""

import json
from collections import Counter
from decimal import Decimal
from pathlib import Path

FIXTURE = Path(__file__).with_name('representative')
# Physical name, nested source path, typed carrier. State columns follow OPTIONAL order.
FIELDS = {
    'seq': ('audit.seq', 'Int64'),
    'score': ('audit.score', 'Float64'),
    'text_code': ('audit.text_code', 'String'),
    'flag': ('audit.flag', 'Bool'),
    'pid': ('process.pid', 'UInt32'),
    'parent_pid': ('process.parent.pid', 'Nullable(UInt32)'),
    'auid': ('linux.auid', 'Nullable(Int32)'),
    'file': ('linux.file', 'Nullable(String)'),
    'tags': ('tags', 'Array(String)'),
    'codes': ('audit.codes', 'Array(Int64)'),
    'steps': ('audit.steps', 'Array(Tuple(code Int64, args Array(String)))'),
    'category': ('event.category', 'LowCardinality(String)'),
    'outcome': ('event.outcome', 'LowCardinality(String)'),
    'name': ('process.name', 'LowCardinality(String)'),
    'cmd': ('process.command_line', 'String'),
}
OPTIONAL = ('parent_pid', 'auid', 'file', 'tags', 'codes')
HOT = ('category', 'outcome', 'name', 'cmd', 'file', 'pid')
I64 = (-(2**63), 2**63 - 1)
U32 = (0, 2**32 - 1)
I32 = (-(2**31), 2**31 - 1)


def refuse(reason):
    raise ValueError(reason)


def object_pairs(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            refuse(f'duplicate key {key}')
        if '.' in key:
            refuse(f'dotted key {key}')
        obj[key] = value
    return obj


def shape(value, required, optional=()):
    if type(value) is not dict or not set(required) <= value.keys() <= set(required) | set(optional):
        refuse(f'shape: expected {required} and optional {optional}')
    return value


def integer(value, bounds, reason='integer'):
    if type(value) is not int or not bounds[0] <= value <= bounds[1]:
        refuse(reason)


def string(value):
    if type(value) is not str:
        refuse('string')


def array(value, member):
    if type(value) is not list:
        refuse('array')
    for entry in value:
        member(entry)


def step(value):
    shape(value, ('code', 'args'))
    integer(value['code'], I64)
    array(value['args'], string)


def optional(obj, key, validate):
    if key in obj and obj[key] is not None:
        validate(obj[key])


def decode(line):
    obj = json.loads(
        line,
        object_pairs_hook=object_pairs,
        parse_float=Decimal,
        parse_constant=lambda _: refuse('nonfinite'),
    )
    shape(obj, ('event_id', 'observed_us', 'event', 'process', 'linux', 'audit'), ('tags',))
    string(obj['event_id'])
    if not obj['event_id'] or '#' in obj['event_id']:
        refuse('identity')
    # Clock domain chosen within DateTime64(6) on the pinned image.
    integer(obj['observed_us'], (-1000000, 1000000), 'clock')
    ev = shape(obj['event'], ('category', 'outcome'))
    string(ev['category'])
    string(ev['outcome'])
    proc = shape(obj['process'], ('name', 'command_line', 'pid', 'parent'))
    string(proc['name'])
    string(proc['command_line'])
    integer(proc['pid'], U32)
    optional(shape(proc['parent'], (), ('pid',)), 'pid', lambda v: integer(v, U32))
    linux = shape(obj['linux'], (), ('auid', 'file'))
    optional(linux, 'auid', lambda v: integer(v, I32))
    optional(linux, 'file', string)
    audit = shape(obj['audit'], ('seq', 'score', 'text_code', 'flag', 'steps'), ('codes',))
    integer(audit['seq'], I64)
    if type(audit['score']) is not Decimal or audit['score'] not in (Decimal('-1.5'), Decimal('0.125')):
        refuse('float_domain')
    audit['score'] = float(audit['score'])
    string(audit['text_code'])
    if type(audit['flag']) is not bool:
        refuse('boolean')
    array(audit['steps'], step)
    optional(audit, 'codes', lambda v: array(v, lambda n: integer(n, I64)))
    optional(obj, 'tags', lambda v: array(v, string))
    return obj


def staging(event, ordinal):
    body = dict(event)
    event_id = body.pop('event_id')
    row = {'ordinal': ordinal, 'event_id': event_id, 'observed_us': body['observed_us'], 'body': body}
    cold = {
        'audit': body['audit'],
        'process': {'parent': body['process']['parent']},
        'linux': {k: v for k, v in body['linux'].items() if k == 'auid'},
    }
    if 'tags' in body:
        cold['tags'] = body['tags']
    row['cold'] = cold
    for name, (path, ty) in FIELDS.items():
        parent = body
        *prefix, key = path.split('.')
        for part in prefix:
            parent = parent[part]
        value = parent.get(key)
        if name in OPTIONAL:
            row[name + '_state'] = 0 if key not in parent else 1 if value is None else 2
        row[name] = [] if value is None and ty.startswith('Array(') else value
    return row


def canonical(value):
    # Python equality aliases Bool and integers, and can equate Float64 and Int64.
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def exact_multiset(actual, expected):
    got, want = (Counter(map(canonical, values)) for values in (actual, expected))
    if got != want:
        raise AssertionError(f'missing={want - got}; extra={got - want}')


def oracle(fixture=FIXTURE):
    expected = json.loads((fixture / 'expected.json').read_text())
    return [dict(zip(expected['columns'], row, strict=True)) for row in expected['rows']], expected
