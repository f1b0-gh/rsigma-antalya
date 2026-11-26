"""Live typed endpoint/NULL counterexamples for the experimental integer algebra."""
import operator
from common import Case, convert
from harness import Query, equivalent, UnsupportedProfile
from conversion import error_record
from scalar import Profile, integer_comparison, all_equal, any_equal, negate


def verify(client,binary):
    records=[]
    for signed in (True,False):
        for bits in (8,16,32,64):
            ty=('Int' if signed else 'UInt')+str(bits)
            for nullable in (False,True):
                sql_type='Nullable('+ty+')' if nullable else ty
                profile=Profile('Value',sql_type);low,high=profile.bounds()
                values=sorted({low,low+1,high-1,high,*[v for v in (-1,0,2,3,4,5) if low<=v<=high]})
                if nullable:values.append(None)
                client.raw('DROP TABLE IF EXISTS exp_boundary')
                client.raw(f'CREATE TABLE exp_boundary (id UInt64,Value {sql_type}) ENGINE=Memory')
                client.raw('INSERT INTO exp_boundary VALUES '+','.join('('+str(i)+','+('NULL' if v is None else str(v))+')' for i,v in enumerate(values)))
                for op,modifier,compare in [('=','',operator.eq),('>','|gt',operator.gt),('>=','|gte',operator.ge),('<','|lt',operator.lt),('<=','|lte',operator.le)]:
                    for literal in (low-1,low,4,high,high+1):
                        case=Case('endpoint',"{'Value"+modifier+"': "+str(literal)+'}',())
                        if not -(2**63)<=literal<=2**64-1:
                            try:convert(case,'rsigma_ch',binary,0,1)
                            except RuntimeError as error:
                                records.append({'type':sql_type,'op':op,'literal':literal,'status':'expected_parser_refusal','causes':error_record(error)})
                            else:raise ValueError('Expected upstream integer-domain refusal')
                            try:integer_comparison(profile,op,literal)
                            except UnsupportedProfile:pass
                            else:raise ValueError('Experimental literal-domain guard missing')
                            continue
                        compiled=convert(case,'rsigma_ch',binary,0,1)
                        generated,=compiled['queries']
                        prefix='SELECT * FROM events WHERE '
                        if not generated.startswith(prefix):raise ValueError('Unexpected generated detection SQL')
                        generated=generated.replace(prefix,'SELECT * FROM exp_boundary WHERE ',1)
                        oracle=[[i] for i,v in enumerate(values) if v is not None and compare(v,literal)]
                        native=integer_comparison(profile,op,literal)
                        for route,query in [('generated',Query('SELECT id FROM ('+generated+') ORDER BY id',dict(compiled.get('settings',[])))),('experimental',Query('SELECT id FROM exp_boundary WHERE '+native+' ORDER BY id'))]:
                            equivalent(client.execute(query)[0],oracle)
                        records.append({'type':sql_type,'op':op,'literal':literal,'matches':len(oracle),'status':'equivalent'})
                for predicate,oracle in [(all_equal(profile,[2,4]),[]),
                        (any_equal(profile,[2,4.0]),[[i] for i,v in enumerate(values) if v in (2,4)]),
                        (negate(any_equal(profile,[2,4])),[[i] for i,v in enumerate(values) if v not in (2,4)])]:
                    equivalent(client.execute(Query('SELECT id FROM exp_boundary WHERE '+predicate+' ORDER BY id'))[0],oracle)
                    records.append({'type':sql_type,'predicate':predicate,'status':'equivalent'})
    client.raw('DROP TABLE exp_boundary')
    return records
