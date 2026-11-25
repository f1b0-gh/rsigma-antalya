"""Fail closed on corrupt receipts and malformed engine evidence."""
import json
import tempfile
from pathlib import Path
import unittest
from normalization import digest, verify_receipt
from runtime import CampaignError, command
from run import canonical_daemon, canonical_sql
from scenarios import SCENARIOS


class BoundaryTests(unittest.TestCase):
    def test_receipt_binds_both_objects_and_contract(self):
        with tempfile.TemporaryDirectory(prefix='pipeline-contract-') as temporary:
            root = Path(temporary)
            source, output = root/'input', root/'events'
            source.write_bytes(b'public XML')
            output.write_bytes(b'normalized')
            receipt = {'contract':'normalizr.event/2', 'mapping':'windows-zeek/2',
                       'input_sha256':digest(source), 'output_sha256':digest(output),
                       'records':4, 'accepted':4, 'rejected':0, 'unsupported':0}
            verify_receipt(receipt, source, output)
            for key, value in [('contract','normalizr.event/1'), ('mapping','windows-zeek/1'),
                               ('records',3), ('accepted',3), ('input_sha256','0'*64),
                               ('output_sha256','0'*64)]:
                with self.subTest(key=key), self.assertRaises(CampaignError):
                    verify_receipt(dict(receipt, **{key:value}), source, output)
            output.write_bytes(b'corrupted')
            with self.assertRaises(CampaignError):
                verify_receipt(receipt, source, output)

    def test_daemon_refuses_wrong_rule_and_modified_event(self):
        row = {'event_id':'one', 'timestamp':1}
        with self.assertRaises(CampaignError):
            canonical_daemon([{'rule_id':'other'}], SCENARIOS[0], [row])
        with self.assertRaises(CampaignError):
            canonical_daemon([{'rule_id':SCENARIOS[0].rule_id, 'event':dict(row, timestamp=2)}],
                             SCENARIOS[0], [row])

    def test_sql_requires_completed_query_even_for_empty_rows(self):
        for queries in ([], [{'rule_id':SCENARIOS[0].rule_id, 'completed':False, 'rows':[]}]):
            with self.assertRaises(CampaignError):
                canonical_sql({'queries':queries}, SCENARIOS[0], [])

    def test_aggregate_does_not_coerce_bad_evidence(self):
        for value in (2.9, "2", True, float("inf")):
            alert = {'rule_id':SCENARIOS[1].rule_id, 'event_refs':[], 'timespan_secs':5,
                     'group_key':[['host','host']], 'aggregated_value':value}
            with self.subTest(value=value), self.assertRaises(CampaignError):
                canonical_daemon([alert], SCENARIOS[1], [])

    def test_already_crashed_daemon_is_not_a_graceful_stop(self):
        import subprocess, sys
        from runtime import Daemon
        with tempfile.TemporaryDirectory(prefix='pipeline-exit-') as temporary:
            daemon = Daemon('unused', temporary, 'unused')
            daemon.process = subprocess.Popen([sys.executable, '-c', 'raise SystemExit(17)'])
            daemon.process.wait()
            with self.assertRaises(CampaignError):
                daemon.stop()

    def test_process_failure_and_timeout_are_not_empty_success(self):
        import sys
        with tempfile.TemporaryDirectory(prefix='pipeline-process-') as temporary:
            with self.assertRaises(CampaignError):
                command([sys.executable, '-c', 'raise SystemExit(7)'], Path(temporary)/'failed')
            with self.assertRaises(CampaignError):
                command([sys.executable, '-c', 'import time; time.sleep(30)'],
                        Path(temporary)/'timeout', timeout=.05)


if __name__ == '__main__':
    unittest.main()
