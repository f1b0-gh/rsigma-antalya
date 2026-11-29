"""Physical SQL prototypes. Preparation and storage are separate from query latency."""
from catalogue import Experiment
from math import gcd
from common import CASES_BY_NAME, expected
from harness import Query


def multiplier(size):
    return 104729 if gcd(104729,size)==1 else 104731


def sparse(size, table='exp_sparse', order='id', block=None):
    return [f'DROP TABLE IF EXISTS {table}',
            f'CREATE TABLE {table} (id UInt64, Value Int64, wide String) ENGINE=MergeTree ORDER BY {order}',
            f"INSERT INTO {table} SELECT number, toInt64((number*{multiplier(size)})%{size}), repeat(toString(number%10),256) FROM numbers({size})"+(f' SETTINGS max_insert_block_size={block}' if block else '')]


def pair(identifier,scope,before,after,oracle,preparation=None,case=None,settings=None):
    return Experiment(identifier,scope,{'before':Query(before,settings or {}),'after':Query(after,settings or {})},oracle,{},[],case,preparation,'physical_microprobe')


def experiments(binary,size):
    numeric=CASES_BY_NAME['numeric'];contains=CASES_BY_NAME['contains']
    n=expected(numeric,size);text=expected(contains,size)
    result=[]
    result.append(pair(11,'Typed extraction versus parsing a retained JSON field; preparation is charged separately',
        "SELECT count() FROM events WHERE JSONExtractInt(payload,'Value') >= 4",
        'SELECT count() FROM exp_extracted WHERE Value >= 4',[[n]],
        ['DROP TABLE IF EXISTS exp_extracted',"CREATE TABLE exp_extracted ENGINE=MergeTree ORDER BY id AS SELECT id, JSONExtractInt(payload,'Value') AS Value FROM events"],numeric))
    result.append(pair(12,'Precomputed ASCII case normalization; Unicode is outside this generated profile',
        "SELECT count() FROM events WHERE position(lowerUTF8(E),'attack')>0",
        "SELECT count() FROM events WHERE position(ENorm,'attack')>0",[[text]],case=contains))
    result.append(pair(13,'Explicit missing state versus JSONHas; null and present are distinct controls',
        "SELECT count() FROM exp_presence WHERE NOT JSONHas(payload,'Optional')",
        'SELECT count() FROM exp_presence WHERE state=0',[[sum(i%8 in (0,3) for i in range(size))]],
        ['DROP TABLE IF EXISTS exp_presence',"CREATE TABLE exp_presence ENGINE=MergeTree ORDER BY id AS SELECT id, multiIf(id%8 IN (0,3), '{}',id%8=6,'{\"Optional\":null}','{\"Optional\":\"\"}') AS payload, toUInt8(multiIf(id%8 IN (0,3),0,id%8=6,1,2)) AS state FROM events"]))
    # Same filter, clock and aggregate; only the physical group key changes.
    select="SELECT toUnixTimestamp64Micro(toDateTime64(toStartOfInterval(`@timestamp`,INTERVAL 10 SECOND),6,'UTC')), {group} AS g, count() FROM events WHERE position(lowerUTF8(E),'attack')>0 GROUP BY 1,g ORDER BY 1,g"
    result.append(pair(14,'Non-null String groups: canonical string cast versus native grouping',
        select.format(group="CAST(toString(User),'Nullable(String)')"),select.format(group='User'),
        [list(v) for v in expected(CASES_BY_NAME['count'],size)]))
    identity=(3*pow(multiplier(size),-1,size))%size
    wide=str(identity%10)*256
    result.append(pair(15,'Complete selective evidence retrieval; no omission of original payload cost',
        'SELECT id,wide FROM exp_sparse WHERE Value=3 ORDER BY id',
        'SELECT id,wide FROM exp_sparse WHERE id IN (SELECT id FROM exp_sparse WHERE Value=3) ORDER BY id',
        [[identity,wide]],sparse(size)))
    result.append(pair(16,'Observe engine column pruning rather than assuming SELECT star reads everything',
        'SELECT count() FROM (SELECT * FROM events WHERE Value>=4)',
        'SELECT count() FROM (SELECT id FROM events WHERE Value>=4)',[[n]],case=numeric))
    limit=max(1,size//10);count=sum(i%8 in numeric.ids for i in range(limit))
    result.append(pair(17,'Same bounded source rule, with an early cheap predicate; no shortened correlation history',
        f"SELECT count() FROM events WHERE JSONExtractInt(payload,'Value')>=4 AND id<{limit}",
        f"SELECT count() FROM events PREWHERE id<{limit} WHERE JSONExtractInt(payload,'Value')>=4",[[count]],settings={'optimize_move_to_prewhere':'0'}))
    result.append(pair(18,'Unique permuted values: sort-key read amplification, independent of predicate generation',
        'SELECT count() FROM exp_unsorted WHERE Value=3','SELECT count() FROM exp_sorted WHERE Value=3',[[1]],
        sparse(size,'exp_unsorted')+sparse(size,'exp_sorted','Value')))
    p=pair(19,'Alternative ordering projection; actual selection verified in EXPLAIN at each size',
        'SELECT count() FROM exp_projected WHERE Value=3','SELECT count() FROM exp_projected WHERE Value=3',[[1]],
        sparse(size,'exp_projected')+['ALTER TABLE exp_projected ADD PROJECTION by_value (SELECT * ORDER BY Value)',
        'ALTER TABLE exp_projected MATERIALIZE PROJECTION by_value SETTINGS mutations_sync=2'])
    p.variants['after']=Query(p.variants['after'].sql,{'optimize_use_projections':'1'});result.append(p)
    result.append(pair(20,'PREWHERE on a selective predicate with a retained wide column',
        'SELECT sum(length(wide)) FROM exp_sparse WHERE Value=3',
        'SELECT sum(length(wide)) FROM exp_sparse PREWHERE Value=3',[[256]],sparse(size),settings={'optimize_move_to_prewhere':'0'}))
    p=pair(21,'Bloom filter on permuted high-cardinality integers; exact predicate still runs',
        'SELECT count() FROM exp_indexed WHERE Value=3','SELECT count() FROM exp_indexed WHERE Value=3',[[1]],
        sparse(size,'exp_indexed')+['ALTER TABLE exp_indexed ADD INDEX value_bloom Value TYPE bloom_filter(0.01) GRANULARITY 1',
        'ALTER TABLE exp_indexed MATERIALIZE INDEX value_bloom SETTINGS mutations_sync=2'])
    p.variants['after']=Query(p.variants['after'].sql,{'use_skip_indexes':'1'});result.append(p)
    p=pair(22,'Ngram text index for an ASCII substring; exact LIKE remains, no token substitution',
        "SELECT count() FROM exp_text WHERE ENorm LIKE '%attack%'","SELECT count() FROM exp_text WHERE ENorm LIKE '%attack%'",[[text]],
        ['DROP TABLE IF EXISTS exp_text','CREATE TABLE exp_text ENGINE=MergeTree ORDER BY id AS SELECT id,ENorm FROM events',
        'ALTER TABLE exp_text ADD INDEX text_idx ENorm TYPE text(tokenizer=ngrams(3)) GRANULARITY 1',
        'ALTER TABLE exp_text MATERIALIZE INDEX text_idx SETTINGS mutations_sync=2'])
    p.variants['after']=Query(p.variants['after'].sql,{'use_skip_indexes':'1'});result.append(p)
    regex=CASES_BY_NAME['regex'];r=expected(regex,size)
    result.append(pair(23,'Required literal prefix for this anchored ASCII regex only',
        "SELECT count() FROM events WHERE match(E_case,'^ATTACK(\\\\.EXE)?$')",
        "SELECT count() FROM events WHERE startsWith(E_case,'ATTACK') AND match(E_case,'^ATTACK(\\\\.EXE)?$')",[[r]],case=regex))
    count=sum(i%8 in (0,1,2,3,5,6) for i in range(size))
    result.append(pair(24,'Three literal substring alternatives on pre-normalized ASCII data',
        "SELECT count() FROM events WHERE position(ENorm,'attack')>0 OR position(ENorm,'safe')>0 OR position(ENorm,'benign')>0",
        "SELECT count() FROM events WHERE multiSearchAny(ENorm,['attack','safe','benign'])>0",[[count]]))
    return result
