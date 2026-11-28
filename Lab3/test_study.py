import unittest

from run_study import jain_index, percent_change, plan


class StudyTests(unittest.TestCase):
    def test_jain_uses_normalized_speeds(self):
        self.assertAlmostEqual(jain_index([(8, 0), (4, 4)]), 0.9)
        self.assertEqual(jain_index([(4, 4), (8, 8)]), 1.0)
        self.assertIsNone(jain_index([]))

    def test_percent_changes_handle_missing_and_zero_baselines(self):
        self.assertEqual(percent_change(30, 20), 50)
        self.assertEqual(percent_change(0, 5), -100)
        self.assertIsNone(percent_change(1, 0))
        self.assertIsNone(percent_change(2, None))
        self.assertIsNone(percent_change(None, 2))

    def test_study_design_is_unique_within_each_series(self):
        configs = plan()
        self.assertEqual({name: len(set(group)) for name, group in configs.items()},
                         {'A': 36, 'B': 20, 'C': 12})
        self.assertEqual(len(set(configs['A']) & set(configs['B'])), 4)
        self.assertEqual(len(set(configs['A']) & set(configs['C'])), 4)
