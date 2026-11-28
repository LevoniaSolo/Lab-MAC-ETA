import unittest
from collections import Counter
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from faults import FaultPlan, RepeatedLossPlan
from models import DEFAULT_WORKERS
from protections import PROTECTIONS
from run_study import UNRECOVERABLE, compare_at_119, input_tasks, rate, simulate, study_plan


class StudyTests(unittest.TestCase):
    def test_study_has_all_unique_paths_and_required_counts(self):
        cases = study_plan()
        self.assertEqual(Counter(c.series for c in cases), {'A': 32, 'B': 12, 'C': 20})
        self.assertEqual(len({case.path() for case in cases}), 64)
        self.assertEqual(Counter(c.variant.split('_')[0] for c in cases if c.series == 'C'),
                         {'c1': 4, 'c2': 6, 'c3': 6, 'c4': 4})
        self.assertEqual(FaultPlan('message_loss').delivery_drop_limit, 1)
        self.assertIsNone(rate(0, 0))
        self.assertEqual(rate(2, 3), 0.666667)

    def test_repeated_losses_only_touch_target_and_exhaust_exactly_at_three(self):
        for case in (c for c in study_plan() if isinstance(c.fault, RepeatedLossPlan)):
            with self.subTest(mode=case.mode, losses=case.fault.loss_limit):
                result = simulate(case)
                lost = [row for row in result.observation.transport if row['delivery'] == 'dropped']
                self.assertEqual(len(lost), case.fault.loss_limit)
                self.assertTrue(all(r['task_id'] == 1 and r['type'] == 'TASK_COMPLETE' for r in lost))
                self.assertEqual(result.completions[1], 1)
                self.assertEqual(result.deliveries[1], int(case.fault.loss_limit < 3))
                self.assertEqual(result.metrics()['delivery_limits_exhausted'], int(case.fault.loss_limit == 3))

    def test_w3_only_task_has_a_terminal_failure_and_other_results_are_delivered(self):
        tasks = input_tasks(UNRECOVERABLE)
        capability = [[w.id for w in DEFAULT_WORKERS if t.cpu <= w.cpu and t.ram <= w.ram] for t in tasks]
        self.assertEqual(capability[0], ['W3'])
        self.assertTrue(all(set(workers) - {'W3'} for workers in capability[1:]))
        for case in (c for c in study_plan() if c.variant == 'c3_protected'):
            with self.subTest(mode=case.mode):
                result = simulate(case)
                self.assertEqual(result.deliveries, {2: 1, 3: 1})
                self.assertEqual(result.observation.stop_reason, 'terminal_task_failure')
                self.assertIsNone(result.metrics()['makespan'])

    def test_checkpoint_rebuilds_the_exported_prefix_when_run_exceeds_119(self):
        case = next(c for c in study_plan() if c.variant == 'c1_worker_crash')
        specs = input_tasks(case.scenario)
        specs[0] = replace(specs[0], duration=46, deadline=76)
        # Exercise the conditional checkpoint without changing any published workload.
        with patch('run_study.input_tasks', return_value=specs), TemporaryDirectory() as scratch:
            result = simulate(case)
            self.assertGreater(result.finish_time, 119)
            destination = Path(scratch)
            self.assertTrue(compare_at_119(case, result, destination))
            self.assertTrue((destination / 'checkpoint_119/run_state.json').is_file())

    def test_combined_protection_for_duplicate_offer_and_completion(self):
        cases = (c for c in study_plan() if c.variant in ('duplicate_offer', 'duplicate_complete'))
        for case in cases:
            with self.subTest(mode=case.mode, target=case.fault.duplicate_type):
                isolated, combined = simulate(case), simulate(replace(case, defenses=PROTECTIONS))
                self.assertEqual(isolated.observation.start_ticks, combined.observation.start_ticks)
                self.assertEqual(isolated.observation.completion_ticks, combined.observation.completion_ticks)
                self.assertEqual(isolated.deliveries, combined.deliveries)
                self.assertEqual(combined.metrics()['ignored_duplicate_operations'], 1)
                self.assertEqual(combined.metrics()['open_delivery_obligations'], 0)
