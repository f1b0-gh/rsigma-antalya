import json
from pathlib import Path
import tempfile
import unittest

from audit import CaseAudit
from failures import PipelineFailure
from contract import ContractError, IdentityContractError
from replay import selection, write_result


class ReplaySelectionTests(unittest.TestCase):
    def test_result_does_not_replace_preexisting_temporary_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            output = root / 'selection.json'
            evidence = root / 'important.json'
            evidence.write_text('preserve')
            (root / 'selection.json.tmp').symlink_to(evidence)
            write_result(output, {'status': 'verified'})
            self.assertEqual(evidence.read_text(), 'preserve')
            self.assertEqual(json.loads(output.read_text()), {'status': 'verified'})

    def test_projection_error_retains_type_and_cause_in_occurrence_audit(self):
        for failure_type in (ContractError, IdentityContractError):
            with self.subTest(failure=failure_type), tempfile.TemporaryDirectory() as tmp:
                source = Path(tmp) / 'source.xml'
                source.write_bytes(b'<Events/>')
                audit = CaseAudit(tmp, expected_count=1)
                audit.source(source)
                error = failure_type('invalid input')
                audit.failed('normalization', 0, 'n0', error)
                receipt = audit.to_dict()['receipts'][0]
                self.assertEqual(receipt['failure']['code'], error.code.value)

    def test_retains_all_missing_stages_and_verifies_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / 'source.xml'
            source.write_bytes(b'<Events/>')
            audit = CaseAudit(root, expected_count=1)
            audit.source(source)
            coverage = audit.report()
            result = selection(coverage, coverage['replay_manifest'], root)
            self.assertEqual(len(result['items']), 4)
            self.assertFalse(result['redelivery_authorized'])
            self.assertEqual({item['recovery_action'] for item in result['items']},
                             {'verify_existing_effect'})
            source.write_bytes(b'changed')
            with self.assertRaises(PipelineFailure):
                selection(coverage, coverage['replay_manifest'], root)

    def test_omitted_problem_and_untrusted_source_location_are_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / 'source.xml'
            source.write_bytes(b'<Events/>')
            audit = CaseAudit(root, expected_count=1)
            audit.source(source)
            coverage = audit.report()
            changed = json.loads(json.dumps(coverage['replay_manifest']))
            changed['items'].pop()
            with self.assertRaises(PipelineFailure):
                selection(coverage, changed, root)
            with self.assertRaises(PipelineFailure):
                selection(coverage, coverage['replay_manifest'], root / 'elsewhere')

    def test_incomplete_inventory_cannot_yield_empty_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            coverage = CaseAudit(tmp).report()
            with self.assertRaises(PipelineFailure):
                selection(coverage, coverage['replay_manifest'], Path(tmp))


if __name__ == '__main__':
    unittest.main()
