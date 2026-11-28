import unittest

from representative_data import FIXTURE, decode


class Admission(unittest.TestCase):
    def test_lossy_inputs(self):
        line = (FIXTURE / 'events.ndjson').read_text().splitlines()[3]
        for old, new, code in (
            ('"seq":9007199254740993', '"seq":1,"seq":9007199254740993', 'duplicate'),
            ('"seq":9007199254740993', '"seq":"9007199254740993"', 'integer'),
            ('"seq":9007199254740993', '"seq":true', 'integer'),
            ('"seq":9007199254740993', '"seq":9223372036854775808', 'integer'),
            ('"score":0.125', '"score":0.12500000000000000001', 'float_domain'),
            ('"score":0.125', '"score":1', 'float_domain'),
            ('"score":0.125', '"score":NaN', 'nonfinite'),
            ('"observed_us":0', '"observed_us":0.2', 'clock'),
            ('"tags":["a","b","a"]', '"tags":["a",false]', 'string'),
            ('"args":["a,b","a,b",""]', '"args":"a,b,a,b,"', 'array'),
            ('"flag":true', '"flag":1', 'boolean'),
            ('"text_code":"9007199254740993"', '"text_code":9007199254740993', 'string'),
            ('"pid":19', '"pid":4294967296', 'integer'),
            ('"auid":-2147483648', '"auid":2147483648', 'integer'),
            ('"event_id":"epoch"', '"event.id":"epoch"', 'dotted'),
            ('"event_id":"epoch"', '"extra":0,"event_id":"epoch"', 'shape'),
        ):
            with self.subTest(code=code, new=new):
                self.assertIn(old, line)
                with self.assertRaisesRegex(ValueError, code):
                    decode(line.replace(old, new))


class Roundtrip(unittest.TestCase):
    def test_adjacent_integer_clock_state_type_array_and_tied_identity(self):
        from copy import deepcopy

        from representative_data import exact_multiset, oracle

        rows, _ = oracle()
        for key, wrong in [
            ('seq', 9007199254740992),
            ('observed_us', 1),
            ('flag', 1),
            ('tags', ['a', 'b']),
            ('text_code', 9007199254740993),
        ]:
            got = deepcopy(rows)
            got[3][key] = wrong
            with self.subTest(key=key), self.assertRaises(AssertionError):
                exact_multiset(got, rows)
        for index, key, wrong in [
            (0, 'states', [1] * 5),
            (5, 'event_id', 'upper-a'),
            (3, 'steps', rows[3]['steps'][:1]),
        ]:
            got = deepcopy(rows)
            got[index][key] = wrong
            with self.subTest(key=key), self.assertRaises(AssertionError):
                exact_multiset(got, rows)


class DiskAdmission(unittest.TestCase):
    def test_tighter_budget_and_reserve_bound_a_partial_population(self):
        from representative_models import RESERVE, capacity

        for budget, free, rows in [
            (541, RESERVE + 1000, 27),
            (1000, RESERVE + 541, 27),
            (1000, RESERVE + 2000, 50),
            (1000, RESERVE - 1, 0),
        ]:
            with self.subTest(budget=budget, free=free):
                result = capacity(10, 100, 50, budget, free)
                self.assertEqual(result['admitted'], rows)
                self.assertEqual(result['estimate_bytes'], rows * 20)


class InputProvenance(unittest.TestCase):
    def test_same_filename_roles_keep_the_bytes_consumed_after_source_replacement(self):
        import hashlib
        import shutil
        import tempfile
        from pathlib import Path
        from unittest.mock import patch

        from representative_models import snapshot

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            originals = {}
            for role, content in [('rsigma', b'one'), ('matrix', b'two')]:
                folder = root / role
                folder.mkdir()
                path = folder / 'tool'
                path.write_bytes(content)
                path.chmod(0o700)
                originals[role] = path
            private = root / 'private'
            private.mkdir()
            free = shutil.disk_usage(private)._replace(free=10 * 1024**3)
            with patch('representative_models.shutil.disk_usage', return_value=free):
                receipts = snapshot(originals, private)
            for path in originals.values():
                path.write_bytes(b'changed')
            self.assertEqual(set(receipts), {'rsigma', 'matrix'})
            for role, content in [('rsigma', b'one'), ('matrix', b'two')]:
                self.assertEqual((private / role).read_bytes(), content)
                self.assertEqual(receipts[role]['sha256'], hashlib.sha256(content).hexdigest())
