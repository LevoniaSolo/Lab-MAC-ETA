import unittest

from faults import FAULTS, FaultPlan
from reliability_scenarios import BASELINE_ALPHA, BASELINE_HORIZON, reliability_workload
from simulation import Simulation


MODES = ('central', 'cnp')


def run(scenario, mode, fault=FaultPlan(), horizon=BASELINE_HORIZON):
    return Simulation(reliability_workload(scenario), mode, policy='aging',
                      aging_alpha=BASELINE_ALPHA, reservation=True, fault_plan=fault).run(horizon)


class FaultTests(unittest.TestCase):
    def test_none_has_only_original_deliveries(self):
        for scenario in FAULTS:
            for mode in MODES:
                with self.subTest(scenario=scenario, mode=mode):
                    result = run(scenario, mode)
                    metrics = result.metrics()
                    self.assertEqual(metrics['run_status'], 'completed')
                    self.assertEqual(metrics['makespan'], metrics['last_result_at'])
                    self.assertEqual(metrics['arrived'], metrics['unique_delivered'])
                    for key in ('fault_events', 'lost_messages', 'duplicate_deliveries', 'resource_violations'):
                        self.assertEqual(metrics[key], 0)
                    self.assertTrue(all(row['delivery'] == 'delivered' for row in result.observation.transport))

    def test_worker_crash_freezes_computation_and_waits_for_missing_replies(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                result = run('worker_crash', mode, FaultPlan('worker_crash'))
                obs, metrics = result.observation, result.metrics()
                crash, = obs.fault_events
                self.assertEqual(crash['agent'], 'W3')
                self.assertLess(obs.coordinator_accepts[1], crash['tick'])
                self.assertLess(crash['tick'], result.tasks[0].started_at + result.tasks[0].duration)
                self.assertIsNone(result.tasks[0].finished_at)
                self.assertEqual(obs.lost_tasks, {1: crash['tick']})
                self.assertEqual(metrics['unfinished_computations'], 3)
                self.assertEqual(metrics['rounds_open'], 2)
                self.assertTrue(all(r['phase'] == 'collect' and r['awaiting'] == ['W3'] for r in obs.rounds.values()))
                self.assertTrue(all(m.time < crash['tick'] for m in result.messages if m.sender == 'W3'))
                self.assertNotIn(1, obs.coordinator_completions)

    def test_lost_completion_was_sent_and_does_not_change_execution(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                clean = run('message_loss', mode)
                result = run('message_loss', mode, FaultPlan('message_loss'))
                obs, metrics = result.observation, result.metrics()
                self.assertEqual(obs.completion_ticks, clean.observation.completion_ticks)
                lost, = obs.fault_events
                sent, = [m for m in result.messages if m.id == lost['message_id']]
                self.assertEqual((sent.type, sent.task_id), ('TASK_COMPLETE', 1))
                transport, = [row for row in obs.transport if row['message_id'] == sent.id]
                self.assertEqual(transport['delivery'], 'dropped')
                self.assertIn(1, obs.coordinator_accepts)
                self.assertNotIn(1, obs.coordinator_completions)
                self.assertNotIn(1, obs.result_ticks)
                self.assertEqual(metrics['lost_messages'], 1)
                self.assertEqual(metrics['completed'], 3)
                self.assertEqual(metrics['unique_delivered'], 2)
                self.assertEqual(metrics['completed_undelivered'], 1)
                self.assertIsNone(metrics['makespan'])

    def test_false_reports_leave_local_capacity_check_active(self):
        for mode, reported in (('central', 'STATUS_RESPONSE'), ('cnp', 'PROPOSAL')):
            with self.subTest(mode=mode):
                result = run('false_report', mode, FaultPlan('false_report'))
                metrics = result.metrics()
                for fault in result.observation.fault_events:
                    self.assertGreater(fault['before']['resources']['cpu_used'], 0)
                    self.assertEqual(fault['after']['type'], reported)
                    self.assertEqual(fault['after']['payload']['cpu_used'], 0)
                    self.assertEqual(fault['before']['resources']['running_attempts'],
                                     fault['after']['payload']['running_attempts'])
                self.assertGreater(metrics['offer_resource_rejections'], 0)
                self.assertGreater(metrics['reservation_conflicting_candidates'], 0)
                self.assertEqual(metrics['resource_violations'], 0)
                self.assertEqual(metrics['unique_delivered'], 5)
                self.assertEqual(metrics['reservations_open'], 0)

    def test_identical_result_id_and_payload_delivered_twice(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                result = run('message_duplication', mode, FaultPlan('message_duplication'))
                obs, metrics = result.observation, result.metrics()
                event, = obs.fault_events
                self.assertEqual(event['before']['message'], event['after']['message'])
                deliveries = [r for r in obs.transport if r['message_id'] == event['message_id']]
                self.assertEqual([r['delivery'] for r in deliveries], ['delivered', 'duplicate'])
                self.assertEqual(obs.result_ticks[1], [12, 13])
                self.assertEqual(metrics['repeat_result_processing'], 1)
                self.assertEqual(metrics['repeat_starts'], 0)
                self.assertEqual(metrics['repeat_completions'], 0)
                self.assertEqual(metrics['unique_delivered'], 2)
                self.assertEqual(metrics['stop_tick'], obs.result_ticks[2][0])

    def test_duplicate_completion_is_forwarded_without_repeating_computation(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                fault = FaultPlan('message_duplication', duplicate_type='TASK_COMPLETE')
                result = run('message_duplication', mode, fault)
                self.assertEqual(result.completions[1], 1)
                self.assertEqual(len(result.observation.coordinator_completions[1]), 2)
                self.assertEqual(result.deliveries[1], 2)
                self.assertEqual(len({m.id for m in result.messages
                                      if m.type == 'TASK_RESULT' and m.task_id == 1}), 2)

    def test_duplicate_offer_restarts_running_task_without_a_second_reserve(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                fault = FaultPlan('message_duplication', duplicate_type='TASK_OFFER')
                result = run('message_duplication', mode, fault)
                metrics = result.metrics()
                self.assertEqual(result.observation.start_ticks[1], [4, 5])
                self.assertEqual(result.observation.completion_ticks[1], [11])
                self.assertEqual(metrics['repeat_starts'], 1)
                self.assertEqual(metrics['repeat_completions'], 0)
                self.assertEqual(metrics['reservations_created'], 2)
                self.assertEqual(metrics['reservations_released'], 2)
                self.assertEqual(metrics['reservations_open'], 0)
                self.assertEqual(metrics['resource_violations'], 0)

    def test_duplicate_of_last_result_remains_visible_in_transit(self):
        result = run('message_duplication', 'central', FaultPlan('message_duplication', task_id=2))
        obs, metrics = result.observation, result.metrics()
        self.assertEqual(metrics['run_status'], 'completed')
        self.assertEqual(metrics['unique_delivered'], 2)
        self.assertEqual(metrics['duplicate_deliveries'], 0)
        self.assertEqual(len(obs.in_transit), 1)
        self.assertEqual(obs.in_transit[0]['delivery_tick'], metrics['stop_tick'] + 1)

    def test_short_horizon_saves_pending_offer_and_unarrived_tasks(self):
        result = run('worker_crash', 'central', horizon=4)
        obs, metrics = result.observation, result.metrics()
        self.assertEqual(metrics['run_status'], 'horizon_reached')
        self.assertEqual(metrics['stop_tick'], 3)
        self.assertIsNone(metrics['makespan'])
        self.assertIsNone(metrics['last_result_at'])
        self.assertEqual(metrics['arrived'], 1)
        self.assertEqual(metrics['unfinished_computations'], 1)
        self.assertEqual(metrics['reservations_open'], 1)
        self.assertEqual(obs.rounds[1]['phase'], 'offered')
        self.assertEqual(len(obs.reservations), 1)

    def test_scenarios_are_reproducible(self):
        for scenario in FAULTS:
            for mode in MODES:
                with self.subTest(scenario=scenario, mode=mode):
                    fault = FaultPlan(scenario)
                    self.assertEqual(run(scenario, mode, fault), run(scenario, mode, fault))
