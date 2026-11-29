"""Bounded complete-bucket prototypes; no sliding/session equivalence claim."""
from common import CASES_BY_NAME, convert, correlated, expected, Case
from catalogue import Experiment
from harness import Query, UnsupportedProfile
from physical import pair
from contracts import append_only

P="position(lowerUTF8(E),'attack')>0"
BUCKET="toUnixTimestamp64Micro(toDateTime64(toStartOfInterval(`@timestamp`,INTERVAL 10 SECOND),6,'UTC'))"


def selected_counts(size):
    return expected(CASES_BY_NAME['count'],size)


def experiments(binary,size):
    result=[]
    names=['numeric','contains','prefix','empty_string']
    predicates=[];before=[];counts=[]
    for name in names:
        case=CASES_BY_NAME[name];compiled=convert(case,'rsigma_ch',binary,0,1);sql,=compiled['queries']
        prefix='SELECT * FROM events WHERE '
        if not sql.startswith(prefix):
            raise UnsupportedProfile('Generated selection shape changed')
        predicates.append(sql[len(prefix):]);before.append('SELECT count() FROM ('+sql+')');counts.append(expected(case,size))
    result.append(Experiment(25,'Four generated rule predicates share one scan; source predicates are unchanged',
        {'before':Query('',batch=tuple(before)),'after':Query('SELECT '+','.join('countIf('+p+')' for p in predicates)+' FROM events')},
        [counts],{},[],baseline_kind='generated_predicate_batch'))
    shared="JSONExtractInt(payload,'Value')"
    result.append(pair(26,'Two consumers of the same JSON selection; determine whether aliases remove actual work',
        f'SELECT countIf({shared}>=4),sumIf(Value,{shared}>=4) FROM events',
        f'WITH {shared}>=4 AS selected SELECT countIf(selected),sumIf(Value,selected) FROM events',
        [[expected(CASES_BY_NAME['numeric'],size),sum([2,2,99,4,-1,0,8,-2][i%8] for i in range(size) if i%8 in (2,3,6))]]))
    groups=selected_counts(size);total=sum(x[2] for x in groups);squares=sum(x[2]**2 for x in groups)
    result.append(pair(27,'Complete bucket per-group window counts; prefilter zero contributions before window evaluation',
        f'SELECT count(),sum(n) FROM (SELECT id,E,sum(toUInt64({P})) OVER(PARTITION BY User) AS n FROM events) WHERE {P}',
        f'SELECT count(),sum(n) FROM (SELECT id,count() OVER(PARTITION BY User) AS n FROM events WHERE {P})',[[total,squares]]))
    case=CASES_BY_NAME['count'];compiled=convert(case,'rsigma_ch',binary,0,1);reference=correlated(compiled,'event_count')
    predicate=convert(CASES_BY_NAME['contains'],'rsigma_ch',binary,0,1)['queries'][0].removeprefix('SELECT * FROM events WHERE ')
    after=f'SELECT {BUCKET} AS bucket,User,count() AS n FROM events WHERE {predicate} GROUP BY bucket,User HAVING n>=1 ORDER BY bucket,User'
    result.append(Experiment(28,'Native complete fixed-window count with the unchanged generated detection predicate',
        {'before':reference,'after':Query(after)},[list(x) for x in groups],{},[],case))
    # The result is an aggregate witness of both rank streams, not emitted alerts.
    sumrank=sum(x[2]*(x[2]+1)//2 for x in groups)
    window='PARTITION BY User ORDER BY `@timestamp`,id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW'
    q1=f'SELECT sum(n) FROM (SELECT row_number() OVER({window}) AS n FROM events WHERE {P})'
    q2=f'SELECT sum(n) FROM (SELECT sum(toUInt64(1)) OVER({window}) AS n FROM events WHERE {P})'
    q=f'SELECT sum(a),sum(b) FROM (SELECT row_number() OVER({window}) AS a,sum(toUInt64(1)) OVER({window}) AS b FROM events WHERE {P})'
    result.append(Experiment(29,'Two equivalent ranked streams share their sort; fixed complete groups only',
        {'before':Query('',batch=(q1,q2)),'after':Query(q)},[[sumrank,sumrank]],{},[],baseline_kind='window_microprobe'))
    child=f'SELECT User,count() AS n FROM events WHERE {P} GROUP BY User'
    result.append(pair(30,'Materialized child reuse by two parent aggregates; child preparation is separately charged',
        f'WITH child AS ({child}) SELECT (SELECT sum(n) FROM child),(SELECT max(n) FROM child)',
        'SELECT (SELECT sum(n) FROM exp_child),(SELECT max(n) FROM exp_child)',
        [[total,max((x[2] for x in groups),default=0)]],
        ['DROP TABLE IF EXISTS exp_child','CREATE TABLE exp_child ENGINE=MergeTree ORDER BY User AS '+child]))
    threshold=max(2,min(300,size//8));accepted={x[1] for x in groups if x[2]>=threshold}
    count=0;length=0
    es=['attack','ATTACK','safe','xattacky','/etc/sudoers','benign.exe','ATTACK.EXE','']
    users=['alice','alice','bob','alice','bob','carol','carol','alice']
    for i in range(size):
        if i%8 in (0,1,3,6) and users[i%8]+'-'+str(i//2048) in accepted:
            count+=1;length+=len(es[i%8])
    grouping=f"SELECT User,groupArray(tuple(id,E)) AS evidence FROM events WHERE {P} GROUP BY User HAVING count()>={threshold}"
    deferred=f"SELECT User,groupArray(tuple(id,E)) AS evidence FROM events WHERE {P} AND User IN (SELECT User FROM events WHERE {P} GROUP BY User HAVING count()>={threshold}) GROUP BY User"
    outer='SELECT count(),sum(length(evidence)),sum(arraySum(arrayMap(x->length(x.2),evidence))) FROM ({})'
    result.append(pair(31,'Build original ID/string evidence only for qualifying groups; output is an aggregate witness',
        outer.format(grouping),outer.format(deferred),[[len(accepted),count,length]]))
    before=f'SELECT {BUCKET} AS bucket,User,count() AS n FROM events WHERE {P} GROUP BY bucket,User ORDER BY bucket,User'
    result.append(pair(32,'Exact integer count preaggregation for immutable complete buckets; preparation/storage separate',
        before,'SELECT bucket,User,n FROM exp_preaggregated ORDER BY bucket,User',[list(x) for x in groups],
        ['DROP TABLE IF EXISTS exp_preaggregated','CREATE TABLE exp_preaggregated ENGINE=MergeTree ORDER BY (bucket,User) AS '+before]))
    append_only(range(size),-1)
    split=max(1,size*9//10)
    before=f'SELECT {BUCKET} AS bucket,User,count() AS n FROM exp_append WHERE {P} GROUP BY bucket,User ORDER BY bucket,User'
    preparation=[
        'DROP TABLE IF EXISTS exp_append_mv','DROP TABLE IF EXISTS exp_append',
        'DROP TABLE IF EXISTS exp_state','DROP TABLE IF EXISTS exp_append_plain',
        'CREATE TABLE exp_append_plain AS events',
        f'INSERT INTO exp_append_plain SELECT * FROM events WHERE id<{split}',
        f'INSERT INTO exp_append_plain SELECT * FROM events WHERE id>={split}',
        'CREATE TABLE exp_append AS events',
        'CREATE TABLE exp_state (bucket Int64,User String,n UInt64) ENGINE=SummingMergeTree ORDER BY (bucket,User)',
        f'CREATE MATERIALIZED VIEW exp_append_mv TO exp_state AS SELECT {BUCKET} AS bucket,User,count() AS n FROM exp_append WHERE {P} GROUP BY bucket,User',
        f'INSERT INTO exp_append SELECT * FROM events WHERE id<{split}',
        f'INSERT INTO exp_append SELECT * FROM events WHERE id>={split}',
    ]
    result.append(pair(33,'Append-once, complete immutable bucket count maintained by a materialized view; plain and maintained batch insertion costs recorded',
        before,'SELECT bucket,User,sum(n) FROM exp_state GROUP BY bucket,User ORDER BY bucket,User',[list(x) for x in groups],preparation))
    return result
