import unittest


class BatchScaleTests(unittest.TestCase):
    def test_dispatch_preserves_overlaps_and_payload_without_mutating_response(self):
        from detection_batch_scale import dispatched
        rows = [{'id': '1', 'payload': 'original', '__rsigma_batch_rule': 0},
                {'id': '1', 'payload': 'original', '__rsigma_batch_rule': 1}]
        self.assertEqual(dispatched(rows, ['one', 'two']),
                         [('one', {'id': '1', 'payload': 'original'}),
                          ('two', {'id': '1', 'payload': 'original'})])
        self.assertEqual(rows[0]['__rsigma_batch_rule'], 0)
        for tag in [None, -1, 2, True, '0']:
            with self.assertRaises(ValueError):
                dispatched([{'id': '1', '__rsigma_batch_rule': tag}], ['one', 'two'])

    def test_all_group_sizes_execute_the_same_catalog_exactly_once(self):
        from detection_batch_scale import cases, rule_ids
        items = cases('literal', 512, [1, 2, 4, 8, 16, 32, 64])
        self.assertEqual(len(items), 64)  # Exporter's maximum case count.
        for size in [2, 4, 8, 16, 32, 64]:
            groups = [item for item in items if item['name'].startswith(f'{size}-')]
            ids = [line.removeprefix('id: ') for item in groups
                   for line in item['yaml'].splitlines() if line.startswith('id: ')]
            self.assertEqual(ids, rule_ids())
            self.assertTrue(all(item['batch'] for item in groups))

    def test_oracle_includes_overlap_empty_rule_and_all_original_fields(self):
        from detection_batch_scale import oracle, rule_ids
        for kind in ['literal', 'regex', 'dense']:
            rows = oracle(kind, 128)
            ids = rule_ids()
            self.assertEqual([r for rule, r in rows if rule == ids[0]],
                             [r for rule, r in rows if rule == ids[1]])
            self.assertFalse(any(rule == ids[2] for rule, _ in rows))
            self.assertTrue(all(set(row) == {'id', 'ts', 'tenant', 'E', 'wide', 'payload'}
                                for _, row in rows))
