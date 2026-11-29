import copy
import unittest
from measure_runner import validate


class ReportContract(unittest.TestCase):
    def report(self, mode='success', rows=1000, workers=2):
        return dict(mode=mode, rows=rows, workers=workers, peak_staged_bytes=4096,
                    final_staged_bytes=0, final_slots=workers if mode == 'drop' else 0,
                    verified_rows=rows * workers if mode == 'success' else 0,
                    terminal_verified=True, capacity_checked=True,
                    terminal=['Succeeded'] * workers,
                    cancellation_uncertain=0, reconciled=0,
                    retained_result_checked=mode == 'success',
                    results_unpublishable=mode != 'success')

    def test_reports_require_the_selected_outcome_and_capacity_evidence(self):
        for mode in ('success', 'limit', 'cancel', 'drop'):
            report = self.report(mode)
            validate(report, mode, 1000, 2)
            mutations = [('mode', 'different'), ('rows', 999), ('workers', 1),
                         ('peak_staged_bytes', 8 * 1024 * 1024 + 1),
                         ('final_staged_bytes', 1), ('terminal_verified', False),
                         ('capacity_checked', False), ('verified_rows', 123)]
            mutations.extend([('terminal', []), ('terminal', ['Unknown'] * 2),
                              ('peak_staged_bytes', 0), ('verified_rows', True),
                              ('reconciled', 1), ('cancellation_uncertain', -1)])
            mutations.append(('final_slots', 0 if mode == 'drop' else 2))
            mutations.append(('retained_result_checked', False) if mode == 'success'
                             else ('results_unpublishable', False))
            for name, value in mutations:
                changed = copy.deepcopy(report)
                changed[name] = value
                with self.subTest(mode=mode, field=name), self.assertRaises(ValueError):
                    validate(changed, mode, 1000, 2)

    def test_proven_failure_is_only_valid_for_discarded_results(self):
        for mode in ('limit', 'cancel', 'drop'):
            report = self.report(mode)
            report['terminal'] = ['Failed', 'Cancelled']
            validate(report, mode, 1000, 2)
        report = self.report()
        report['terminal'] = ['Failed', 'Succeeded']
        with self.assertRaises(ValueError):
            validate(report, 'success', 1000, 2)


if __name__ == '__main__':
    unittest.main()
