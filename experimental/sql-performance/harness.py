"""Experimental measurements: independent admission precedes every timing series."""
from dataclasses import dataclass, field, asdict
import hashlib
import json
import statistics
import time
import uuid


@dataclass(frozen=True)
class Query:
    sql: str
    settings: dict = field(default_factory=dict)
    batch: tuple = ()
    format: str = 'JSON'


class SemanticMismatch(ValueError):
    def __init__(self, actual, expected):
        self.actual = actual
        self.expected = expected
        super().__init__('Exact result oracle mismatch')


class UnsupportedProfile(ValueError):
    pass


class EngineError(RuntimeError):
    pass


def equivalent(actual, expected):
    if actual != expected:
        raise SemanticMismatch(actual, expected)


def classify(error):
    if isinstance(error, SemanticMismatch):
        return 'semantic_mismatch'
    if isinstance(error, UnsupportedProfile):
        return 'unsupported_profile'
    return 'engine_error'


def digest(value):
    return hashlib.sha256(json.dumps(value, separators=(',', ':'), sort_keys=True).encode()).hexdigest()


def summary(samples):
    values = sorted(v['wall_ns'] for v in samples)
    return {'samples': len(values), 'median_ns': statistics.median(values),
            'p95_ns': values[min(len(values)-1, (95*len(values)+99)//100-1)],
            'minimum_ns': values[0], 'maximum_ns': values[-1]}


def measure(execute, queries, oracle, warmups=2, repeats=7):
    if not queries or not 0 <= warmups <= 10 or not 1 <= repeats <= 100:
        raise ValueError('Invalid measurement bounds')
    names = list(queries)
    result = {'queries': {k: asdict(v) for k,v in queries.items()}, 'order': [],
              'samples': {k: [] for k in names}, 'expected': oracle,
              'warmups': warmups, 'repeats': repeats}
    for iteration in range(warmups + repeats):
        offset = iteration % len(names)
        order = names[offset:] + names[:offset]
        result['order'].append(order)
        for name in order:
            try:
                actual, timing = execute(queries[name])
                equivalent(actual, oracle)
            except Exception as error:
                # Preserve the original typed error and cause; failed series have no summaries.
                error.measurement_failure = {'route': name, 'iteration': iteration,
                    'phase': 'warmup' if iteration < warmups else 'sample', 'partial': result}
                raise
            if iteration >= warmups:
                result['samples'][name].append(timing)
    result['summaries'] = {k: summary(v) for k,v in result['samples'].items()}
    return result


def failure_details(error):
    details = dict(getattr(error, 'measurement_failure', {}))
    if isinstance(error, SemanticMismatch):
        details.update(actual=error.actual, expected=error.expected)
    stderr = getattr(error, 'stderr', None)
    if stderr is not None:
        details['stderr'] = str(stderr)[:5000]
    return details


def decode_count_tsv(text):
    value = text.removesuffix('\n')
    if not value or not value.isascii() or not value.isdigit():
        raise ValueError('Expected exactly one unsigned count in TSV')
    return [[int(value)]]


class Client:
    """Same fixed resource limits as the published benchmark; counters are optional."""
    query_size_limit = 1024**2

    def __init__(self, services):
        self.services = services
        self.ids = []

    def raw(self, sql, settings=None, body=None):
        options = {'max_threads': '2', 'max_memory_usage': str(1024**3),
                   'max_execution_time': '60', 'max_query_size': str(self.query_size_limit),
                   'use_query_cache': '0', 'use_query_condition_cache': '0',
                   'use_uncompressed_cache': '0', 'enable_filesystem_cache': '0',
                   'use_skip_indexes': '0', 'optimize_use_projections': '0',
                   'output_format_json_quote_64bit_integers': '0', 'log_queries': '1'}
        options.update(settings or {})
        for key,limit in [('max_memory_usage',1024**3),('max_threads',2),('max_execution_time',60),('max_query_size',self.query_size_limit)]:
            if not 1 <= int(options[key]) <= limit:
                raise ValueError('Experiment cannot disable or raise the benchmark resource cap: '+key)
        query_id = 'rsigma-experiment-' + uuid.uuid4().hex
        options['query_id'] = query_id
        self.ids.append(query_id)
        if body is None:
            response = self.services.session.post(self.services.ch, params=options, data=sql.encode(), timeout=90)
        else:
            response = self.services.session.post(self.services.ch, params=dict(options, query=sql), data=body, timeout=90)
        if not response.ok:
            raise EngineError('Antalya HTTP '+str(response.status_code)+': '+response.text[:5000])
        return response.text, query_id

    def rows(self, sql, settings=None):
        text, query_id = self.raw(sql+' FORMAT JSON', settings)
        result = json.loads(text)
        columns = [v['name'] for v in result['meta']]
        return [[r[c] for c in columns] for r in result['data']], dict(result.get('statistics', {}), query_id=query_id, response_bytes=len(text.encode()))

    def execute(self, query):
        start = time.perf_counter_ns()
        if query.batch:
            rows, stats = [], []
            for sql in query.batch:
                values, counters = self.rows(sql, query.settings)
                rows.extend(values)
                stats.append(counters)
            actual = [list(v for row in rows for v in row)]
        elif query.format == 'TabSeparated':
            text, query_id = self.raw(query.sql+' FORMAT TabSeparated', query.settings)
            actual, stats = decode_count_tsv(text), {'query_id': query_id, 'response_bytes': len(text.encode())}
        elif query.format == 'JSON':
            actual, stats = self.rows(query.sql, query.settings)
        else:
            raise UnsupportedProfile('Unsupported result format')
        return actual, {'wall_ns': time.perf_counter_ns()-start, 'engine': stats}

    def plans(self, query):
        result = {'sql_bytes': len(query.sql.encode()), 'batch': bool(query.batch)}
        if query.batch:
            return result
        for label, prefix in [('actions', 'EXPLAIN actions=1 '), ('pipeline', 'EXPLAIN PIPELINE '), ('indexes', 'EXPLAIN indexes=1 ')]:
            try:
                result[label] = self.raw(prefix+query.sql, query.settings)[0]
            except EngineError as error:
                result[label] = {'status': 'unavailable', 'error': str(error)}
        return result

    def counters(self):
        try:
            self.raw('SYSTEM FLUSH LOGS')
            rows, _ = self.rows("SELECT query_id, query_duration_ms, read_rows, read_bytes, memory_usage, ProfileEvents FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'rsigma-experiment-') ORDER BY event_time_microseconds")
            return {'status': 'available', 'rows': rows}
        except EngineError as error:
            return {'status': 'unavailable', 'reason': str(error)}
