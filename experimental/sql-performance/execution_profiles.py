"""Engine and transport controls, reported separately from compiler improvements."""
from common import CASES_BY_NAME, convert, expected
from harness import Query
from catalogue import Experiment
from physical import sparse, pair


def experiments(binary,size):
    case = CASES_BY_NAME['numeric']
    compiled = convert(case, 'rsigma_ch', binary, 0, 1, direct_count=True)
    sql, = compiled['queries']
    base = Query(sql, dict(compiled['settings']))
    oracle = [[expected(case, size)]]
    result=[]
    result.append(Experiment(34,'One versus two query threads within the same two-CPU service quota',
        {'before':Query(base.sql,dict(base.settings,max_threads='1')),'after':Query(base.sql,dict(base.settings,max_threads='2'))},oracle,{},[],case))
    for identifier,scope,settings in [
        (35,'Read block size only; storage layout and resource cap unchanged',{'max_block_size':'8192'}),
        (36,'Expression JIT with identical SQL; warmed result reported separately from first execution',{'compile_expressions':'1','min_count_to_compile_expression':'1'}),
        (37,'Query-condition cache only; query/result cache stays off',{'use_query_condition_cache':'1'}),
    ]:
        before=dict(base.settings)
        if identifier==36:before['compile_expressions']='0'
        if identifier==35:before['max_block_size']='65536'
        result.append(Experiment(identifier,scope,{'before':Query(base.sql,before),'after':Query(base.sql,dict(base.settings,**settings))},oracle,{},[],case))
    result.append(Experiment(38,'One count only: full HTTP and parsing cost, JSON versus strict TSV; same pooled connection',
        {'before':base,'after':Query(base.sql,base.settings,format='TabSeparated')},oracle,{},[],case))
    return result
