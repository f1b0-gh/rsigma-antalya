"""Owned P0 fixtures and a conservative manifest-pruning reference model.

The summary model is NOT wired into Antalya or production source admission.
"""
import hashlib


def events(count):
    if type(count) is not int or not 4096 <= count <= 262144 or count % 4:
        raise ValueError('Expected bounded fixture size divisible by four')
    rows = []
    for i in range(count):
        wide = hashlib.md5(str(i).encode(), usedforsecurity=False).hexdigest().upper()
        rows.append(dict(id=str(i), micros=(i-count//2)*1000000,
                         tenant='b' if i % 8 == 0 else 'a',
                         E='match' if i % 31 == 0 else 'other', wide=wide, payload=wide*8))
    # Late arrivals cross file boundaries; there is no data loss or time rewrite.
    return rows[::2] + rows[1::2]


def layout(rows, order, files):
    if files != 4 or len(rows) % files:
        raise ValueError('Expected four equal-sized fixture files')
    if order == 'arrival':
        ordered = list(rows)
    elif order == 'time':
        ordered = sorted(rows, key=lambda r: (r['micros'], r['tenant'], r['id']))
    elif order == 'tenant':
        ordered = sorted(rows, key=lambda r: (r['tenant'], r['micros'], r['id']))
    else:
        raise ValueError('Unknown physical fixture order')
    size = len(rows)//files
    return [ordered[i*size:(i+1)*size] for i in range(files)]


def can_prune_manifest(summary, start, end):
    """Exclude only proved disjoint DATA manifests for one known partition spec.

    Bounds are inclusive signed partition values; query time is [start,end).
    This narrow model cannot infer field bindings, schema evolution, null
    semantics or arbitrary SQL predicates from metadata supplied by a caller.
    """
    if (type(start) is not int or type(end) is not int or start >= end
            or not -(1 << 63) <= start < end <= (1 << 63)-1):
        raise ValueError('Invalid bounded time interval')
    if (type(summary.get('content')) is not int or summary['content'] != 0
            or summary.get('spec_matches') is not True
            or summary.get('contains_null') is not False):
        return False
    unit = {'identity':1, 'hour':3600000000, 'day':86400000000}.get(summary.get('transform'))
    lo, hi = summary.get('lower'), summary.get('upper')
    if unit is None or type(lo) is not int or type(hi) is not int or lo > hi:
        return False
    if not -(1 << 63) <= lo <= hi <= (1 << 63)-1:
        return False
    if summary.get('transform') in ('hour', 'day') and not -(1 << 31) <= lo <= hi <= (1 << 31)-1:
        return False
    # Integer floor division is essential for pre-epoch partitions.
    return hi < start//unit or lo > (end-1)//unit


def summary_null_flag(value):
    """Avro Boolean may arrive as JSON Boolean or ClickHouse UInt8, never None=false."""
    if type(value) is bool:
        return value
    if type(value) is int and value in (0, 1):
        return bool(value)
    return None


def require_removed_table_refusal(operation, table):
    from harness import EngineError
    try:
        operation()
    except EngineError as error:
        message = str(error)
        if (message.startswith('Antalya HTTP 404: Code: 60.')
                and '(UNKNOWN_TABLE)' in message and "'"+table+"'" in message):
            return {'status': 'refused', 'error': message}
        raise
    raise ValueError('Removed catalogue table remains readable: ' + table)


def require_producer_pruning(counters, query_ids):
    if counters.get('status') != 'available' or len(query_ids) != 3:
        raise ValueError('Expected three producer query counter sets')
    rows = {r[0]: r for r in counters.get('rows', []) if r}
    for query_id, pruned, read in zip(query_ids, (3, 2, 0), (1, 2, 4)):
        row = rows.get(query_id, [])
        if len(row) != 6 or not isinstance(row[5], dict):
            raise ValueError('Missing producer query counters')
        for name, expected in (('IcebergMinMaxIndexPrunedFiles', pruned),
                               ('EngineFileLikeReadFiles', read), ('ParquetReadRowGroups', read)):
            actual = row[5].get(name, 0)
            if type(actual) is not int or actual != expected:
                raise ValueError('Unexpected producer physical access: ' + name)
