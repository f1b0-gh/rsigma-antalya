"""Paired generated-query measurements; every warmup and sample must pass its oracle."""

from execution import admit, execute


def measure(services, case, queries, oracle, warmups=2, repeats=7):
    if not queries or not 0 <= warmups <= 10 or not 1 <= repeats <= 100:
        raise ValueError('Invalid paired measurement bounds')
    names = list(queries)
    samples = {name: [] for name in names}
    order = []
    for iteration in range(warmups + repeats):
        offset = iteration % len(names)
        round_order = names[offset:] + names[:offset]
        order.append(round_order)
        for name in round_order:
            route, compiled = queries[name]
            actual, timing = execute(services, case, route, compiled)
            admit(actual, oracle)
            if iteration >= warmups:
                samples[name].append(timing)
    return dict(queries=queries, expected=oracle, warmups=warmups,
                repeats=repeats, order=order, samples=samples)


def plans(services, compiled):
    """Capture executed actions separately from latency; no clock subtraction."""
    query, = compiled['queries']
    settings = dict(compiled.get('settings', []))
    suffix = ' SETTINGS ' + ','.join(k + '=' + v for k, v in settings.items()) if settings else ''
    select = f'SELECT count() FROM ({query}){suffix}'
    return {'sql_bytes': len(query.encode()),
            'actions': services.ch_query('EXPLAIN actions=1 ' + select),
            'pipeline': services.ch_query('EXPLAIN PIPELINE ' + select),
            'analysis_time': {'status': 'unavailable', 'reason': 'No independently measured analyzer clock'},
            'query_log_counters': {'status': 'unavailable', 'reason': 'Query-log collection not enabled by this harness; per-query response statistics retained'}}
