import importlib.util
from pathlib import Path
import tempfile
import unittest


@unittest.skipUnless(importlib.util.find_spec('pyarrow'), 'optional pyarrow fixture dependency')
class MissingStatisticsTests(unittest.TestCase):
    def test_statistics_control_refuses_a_file_with_timestamp_bounds(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        from run_iceberg_missing_stats import verify_absent_statistics
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'events.parquet'
            table = pa.table({'ts': pa.array([0, 1], type=pa.timestamp('us', tz='UTC'))})
            pq.write_table(table, path)
            with self.assertRaises(ValueError):
                verify_absent_statistics(path)
            pq.write_table(table, path, write_statistics=False)
            self.assertEqual(verify_absent_statistics(path)['groups_without_statistics'], 1)
