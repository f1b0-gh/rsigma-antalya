import unittest
from harness import decode_count_tsv, UnsupportedProfile
from cache import CompilationCache
from contracts import append_only, identical_overlap

class ProfilesTests(unittest.TestCase):
    def test_transport_refuses_extra_rows_columns_and_negative_counts(self):
        self.assertEqual(decode_count_tsv('42\n'),[[42]])
        for value in ('42\n43\n','4\t2\n','-1\n','nan\n'):
            with self.assertRaises(ValueError):decode_count_tsv(value)

    def test_cache_binds_entire_input_and_does_not_cache_failures(self):
        cache=CompilationCache();calls=[]
        def compile(request):calls.append(request);return {'sql':str(request)}
        first=cache.get({'rule':'a','schema':'Int64','binary':'a'},compile)
        self.assertEqual(first,cache.get({'binary':'a','schema':'Int64','rule':'a'},compile))
        for field in ('rule','schema','binary'):
            cache.get(dict(rule='a',schema='Int64',binary='a',**{}) | {field:'b'},compile)
        self.assertEqual(len(calls),4)
        def fail(request):raise ValueError('conversion refused')
        with self.assertRaises(ValueError):cache.get({'invalid':1},fail)
        self.assertEqual(cache.get({'invalid':1},compile),{'sql':"{'invalid': 1}"})

    def test_append_contract_refuses_duplicates_and_old_ids(self):
        append_only([8,9],7)
        for ids in ([8,8],[7,9],[9,8]):
            with self.assertRaises(UnsupportedProfile):append_only(ids,7)

    def test_literals_outside_sigma_integer_domain_are_refused(self):
        from scalar import Profile, integer_comparison, any_equal, interval
        profile=Profile('Value','Int64')
        for value in (-(2**63)-1,2**64):
            for fn in (lambda:integer_comparison(profile,'=',value),lambda:any_equal(profile,[value]),lambda:interval(profile,[('>=',value)])):
                with self.assertRaises(UnsupportedProfile):fn()

    def test_hot_cold_requires_identical_overlapping_payload(self):
        identical_overlap([(1,4),(2,5)],[(1,4),(3,8)])
        with self.assertRaises(UnsupportedProfile):identical_overlap([(1,0)],[(1,4)])
        with self.assertRaises(UnsupportedProfile):identical_overlap([(1,4),(1,4)],[])

if __name__=='__main__':unittest.main()
