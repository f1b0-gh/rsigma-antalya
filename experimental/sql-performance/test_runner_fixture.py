import copy
import unittest
from runner_fixture_4g import IMAGE, validate_owned


class OwnedFixtureTests(unittest.TestCase):
    def test_only_expected_owned_container_can_be_resized(self):
        name = 'antalya-rs-123456abcdef'
        info = {'Name':'/'+name,'Config':{'Image':IMAGE},'State':{'Running':True},
                'HostConfig':{'Memory':1024**3,'NanoCpus':2_000_000_000}}
        validate_owned(info, name)
        for field, value in [('Name','/production'),('Config',{'Image':'other'}),
                             ('State',{'Running':False}),
                             ('HostConfig',{'Memory':4*1024**3,'NanoCpus':2_000_000_000})]:
            changed=copy.deepcopy(info)
            changed[field]=value
            with self.assertRaises(ValueError):
                validate_owned(changed,name)
        with self.assertRaises(ValueError):
            validate_owned(info,'production')
