import copy
import unittest
from probe_runner_spills import admit


class CompleteEvidenceOracleTests(unittest.TestCase):
    def test_complete_evidence_metrics_and_member_multiplicity_are_required(self):
        evidence=[{'detection':'selected','event_id':f'{n:08}','timestamp':100000000} for n in range(0,1024,32)]
        rows=[{'User':'g000000','correlation_bucket':100000000,'__rsigma_batch_rule':i,
               'event_count':32 if i==0 else 2,'value_count':32 if i==0 else 2,
               '__rsigma_contributions':copy.deepcopy(evidence)} for i in range(3)]
        admit(rows,1024)
        for changed in [rows[:-1],rows+[rows[0]],[rows[0],rows[0],rows[2]]]:
            with self.assertRaises(ValueError): admit(changed,1024)
        changed=copy.deepcopy(rows)
        changed[2]['__rsigma_contributions'][-1]['event_id']='00000000'
        with self.assertRaises(ValueError): admit(changed,1024)
        changed=copy.deepcopy(rows)
        changed[1]['value_count']=3
        with self.assertRaises(ValueError): admit(changed,1024)
