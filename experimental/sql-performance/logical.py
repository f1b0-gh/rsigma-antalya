from catalogue import Experiment
from common import CASES_BY_NAME, Case, convert, detection, count_query, identity_query, correlated, expected
from harness import Query
from scalar import Profile, all_equal, any_equal, integer_comparison, interval, negate


def experiments(binary, size):
    p=Profile('Value','Int64')
    definitions=[
        (1,CASES_BY_NAME['numeric_all_list'],all_equal(p,[2,4]),'Validated scalar Int64 contradiction; arrays and float profiles refused'),
        (2,Case('range',"{'Value|gte': 0, 'Value|gt': 3}",(2,3,6)),interval(p,[('>=',0),('>',3)]),'Exact integer range intersection'),
        (3,CASES_BY_NAME['numeric'],integer_comparison(p,'>=',4),'Direct comparison on validated Int64; no narrowing or float promotion'),
        (4,CASES_BY_NAME['numeric'],"accurateCastOrNull(Value,'Int128') >= 4",'Remove type-dispatch branches while retaining the checked Int128 cast'),
        (5,CASES_BY_NAME['contains'],"position(lowerUTF8(E),'attack') > 0",'Validated String and ASCII-only generated data; not a Unicode replacement'),
        (6,CASES_BY_NAME['numeric_mixed_list'],any_equal(p,[2,4.0]),'Mixed integer and small integral float equality on scalar Int64'),
        (7,Case('all_duplicate',"{'Value|all': [2,2]}",(0,1)),all_equal(p,[2,2]),'Duplicate scalar all literals; distinct-array semantics not rewritten'),
        (8,Case('double_negation',"{Value: [2,4]}",(0,1,3),condition='not (not selection)'),any_equal(p,[2,4]),'Double negation of a two-valued integer selection'),
    ]
    result=[]
    for identifier,case,predicate,scope in definitions:
        compiled=convert(case,'rsigma_ch',binary,0,1)
        item=detection(identifier,case,compiled,predicate,size,scope)
        result.append(item)
    expression="toInt64OrNull(toString(Value))"
    before=f'SELECT count() FROM events WHERE {expression} >= 4 AND {expression} <= 99'
    after=f'WITH {expression} AS v SELECT count() FROM events WHERE v >= 4 AND v <= 99'
    result.append(Experiment(9,'Expression sharing only; EXPLAIN decides whether the engine already deduplicates',{'before':Query(before),'after':Query(after)},[[expected(CASES_BY_NAME['numeric'],size)]],{},[],baseline_kind='expression_microprobe'))
    case=CASES_BY_NAME['count'];compiled=convert(case,'rsigma_ch',binary,0,1);q=correlated(compiled,'event_count')
    variants={'before':q}
    for key in ['optimize_group_by_function_keys','optimize_and_compare_chain']:
        variants[key]=Query(q.sql,dict(q.settings,**{key:'1'}))
    result.append(Experiment(10,'One optimizer setting changed per variant; exact complete tumbling buckets',variants,[list(v) for v in expected(case,size)],{},[],case))
    return result
