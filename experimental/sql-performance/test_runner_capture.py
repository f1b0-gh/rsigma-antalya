import unittest
from capture_runner_correlations import build_provenance


class BuildProvenanceTests(unittest.TestCase):
    def test_debug_binary_cannot_be_reported_as_release(self):
        with self.assertRaises(ValueError):
            build_provenance('release', {'build': {'debug_assertions': True}})

    def test_release_and_test_reports_keep_their_actual_profile(self):
        self.assertEqual(build_provenance('release', {'build': {'debug_assertions': False}}),
                         {'profile': 'release', 'debug_assertions': False})
        self.assertEqual(build_provenance('test', {'build': {'debug_assertions': True}}),
                         {'profile': 'test', 'debug_assertions': True})
        with self.assertRaises(ValueError):
            build_provenance('release', {})
