"""Controlled physical fixtures with an independently generated logical source."""
import time
from common import BASE


def enrich(client):
    # These are preparation costs, never hidden in reported query latency.
    steps=[]
    for statement in [
        "ALTER TABLE events ADD COLUMN ENorm String MATERIALIZED lowerUTF8(E)",
        "ALTER TABLE events ADD COLUMN payload String MATERIALIZED concat('{\"Value\":',toString(Value),',\"E\":',toJSONString(E),'}')",
        "ALTER TABLE events MATERIALIZE COLUMN ENorm SETTINGS mutations_sync=2",
        "ALTER TABLE events MATERIALIZE COLUMN payload SETTINGS mutations_sync=2",
    ]:
        start=time.perf_counter_ns();client.raw(statement);steps.append({'sql':statement,'wall_ns':time.perf_counter_ns()-start})
    return steps


def preflight(client):
    rows,_=client.rows('DESCRIBE TABLE events')
    types={r[0]:r[1] for r in rows}
    for column,expected in [('Value','Int64'),('E','String'),('Optional','Nullable(String)'),('Tags','Array(String)')]:
        if types.get(column)!=expected:
            raise ValueError('Experimental physical schema mismatch: '+column)
    return types
