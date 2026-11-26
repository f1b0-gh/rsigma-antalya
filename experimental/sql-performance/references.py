"""Fresh oracle-gated pySigma/Elastic references; never compared across different cases."""
from common import convert, expected
from execution import execute, admit
from harness import summary
from conversion import error_record


def references(services,binary,cases,size,admitted,warmups=2,repeats=7):
    results=[]
    for case in cases:
        for route in ('pysigma_esql','pysigma_lucene'):
            item={'case':case.name,'route':route};results.append(item)
            try:
                compiled=convert(case,route,binary,0,1)
                item['queries']=compiled['queries']
                key=case.name,route
                if size==8:
                    value,_=execute(services,case,route,compiled,identities=case.kind=='detection')
                    admit(value,list(case.ids) if case.kind=='detection' else expected(case,size))
                    admitted.add(key)
                elif key not in admitted:
                    item['status']='not_admitted_on_controls';continue
                samples=[]
                for i in range(1 if size==8 else warmups+repeats):
                    value,timing=execute(services,case,route,compiled)
                    admit(value,expected(case,size))
                    if i>=warmups:samples.append(timing)
                item.update(status='qualified' if size==8 else 'measured',samples=samples)
                if samples:item['summary']=summary(samples)
            except Exception as error:
                item.update(status='excluded',causes=error_record(error))
    return results
