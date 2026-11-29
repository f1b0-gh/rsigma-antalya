from pathlib import Path
import sys
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(1, str(ROOT/'tests/performance'))
from cases import BASE, CASES, Case, expected
from conversion import convert
from harness import Query, UnsupportedProfile
from catalogue import Experiment

CASES_BY_NAME = {c.name:c for c in CASES}


def count_query(compiled):
    sql, = compiled['queries']
    return Query('SELECT count() FROM ('+sql+')', dict(compiled.get('settings',[])))


def identity_query(compiled):
    sql, = compiled['queries']
    return Query('SELECT id FROM ('+sql+') ORDER BY id', dict(compiled.get('settings',[])))


def native_count(predicate, table='events', settings=None):
    return Query('SELECT count() FROM '+table+' WHERE '+predicate, settings or {})


def native_ids(predicate, table='events', settings=None):
    return Query('SELECT id FROM '+table+' WHERE '+predicate+' ORDER BY id', settings or {})


def detection(identifier, case, compiled, predicate, size, scope):
    variants={'before':count_query(compiled), 'after':native_count(predicate)}
    admission={'before':identity_query(compiled),'after':native_ids(predicate)}
    return Experiment(identifier,scope,variants,[[expected(case,size)]],admission,[[i] for i in case.ids],case)


def correlated(compiled, kind):
    sql, = compiled['queries']
    return Query('SELECT correlation_bucket, User, '+kind+' FROM ('+sql+') ORDER BY correlation_bucket, User',dict(compiled.get('settings',[])))
