import unittest
from unittest.mock import patch

from faults import FAULTS, FaultPlan
from models import Message, TaskSpec, TaskStatus
from protections import MAX_ROUNDS, PROTECTIONS, Assignment
from reliability_scenarios import reliability_workload
from simulation import Simulation


MODES = ('central', 'cnp')


def simulation(scenario, mode, protections, fault='none', **kwargs):
    plan = FaultPlan(fault) if isinstance(fault, str) else fault
    return Simulation(reliability_workload(scenario), mode, policy='aging',
                      aging_alpha=0.1, reservation=True, fault_plan=plan,
                      protections=protections, **kwargs)


class ProtectionTests(unittest.TestCase):
    def test_recovery_continues_new_rounds_and_reassigns_worker_crash(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                result = simulation('worker_crash', mode, ('recovery',), 'worker_crash').run(120)
                m = result.metrics()
                self.assertEqual((m['completed'], m['unique_delivered']), (3, 3))
                self.assertEqual(m['recovered_tasks'], 1)
                self.assertEqual(m['reassignments_after_failure'], 1)
                self.assertEqual(m['confirmed_unavailable'], 1)
                self.assertGreater(m['collection_timeouts'], 0)
                self.assertLess(m['new_work_recovery_ticks'], m['task_recovery_ticks'])
                task_attempts = [e for e in result.observation.protection['executions'] if e['task'] == 1]
                first, second = task_attempts
                self.assertEqual((first['worker'], second['worker']), ('W3', 'W2'))
                self.assertNotEqual(first['attempt'], second['attempt'])
                self.assertIsNone(first['finished_at'])
                self.assertEqual(m['recovery_starts'], 1)
                self.assertEqual(m['erroneous_repeat_starts'], 0)

    def test_local_schedule_does_not_use_shared_execution_status(self):
        sim = simulation('message_duplication', 'central', PROTECTIONS)
        sim.tasks[1].status = TaskStatus.COMPLETED
        result = sim.run(120)
        self.assertEqual(result.starts[1], 1)
        self.assertEqual(result.deliveries[1], 1)

    def test_probe_uses_only_local_attempt_and_dispatch_clock(self):
        sim = Simulation([TaskSpec(1, 2, 4, 5, 2, 35, 0)], 'central', protections=('recovery',))
        guard = sim.guard
        attempt = guard.attempts[1] = Assignment(1, 1, 'W3')
        guard.current[1] = 1
        sim.faults = object()
        sim.workers = None
        sim.tasks.clear()
        sim.now = 50
        sim.recovery_tick()
        self.assertFalse(sim.c_outbox)
        sim.record_dispatch(Message(1, 'C', 'W3', 'TASK_OFFER', 1, {'attempt': 1}, sim.now))
        sim.now += guard.window
        sim.recovery_tick()
        self.assertEqual(sim.c_outbox[-1][2], 'ATTEMPT_QUERY')
        self.assertFalse(guard.unavailable)
        sim.now += guard.window
        sim.recovery_tick()
        self.assertFalse(guard.unavailable)
        sim.record_dispatch(Message(2, 'C', 'W3', 'ATTEMPT_QUERY', 1, {'attempt': 1}, sim.now))
        sim.now += guard.window
        sim.recovery_tick()
        self.assertEqual(guard.unavailable['W3'], sim.now)
        self.assertEqual(attempt.phase, 'unavailable_after_probe')

    def test_late_old_attempt_messages_leave_new_attempt_intact(self):
        sim = simulation('worker_crash', 'central', ('recovery',))
        guard = sim.guard
        guard.attempts[1] = Assignment(1, 1, 'W3', phase='unavailable_after_probe', sent_at=0)
        current = guard.attempts[2] = Assignment(2, 1, 'W2')
        guard.current[1] = 2
        for msg_id, kind in enumerate(('TASK_ACCEPT', 'TASK_REJECT', 'TASK_COMPLETE', 'ATTEMPT_STATUS'), 1):
            sim.receive_c(Message(msg_id, 'W3', 'C', kind, 1, {'attempt': 1}, 9))
        self.assertEqual(guard.current, {1: 2})
        self.assertEqual(guard.attempts[2], current)
        self.assertFalse(sim.c_outbox)
        self.assertEqual(guard.stats['ignored_stale_attempt_messages'], 4)

    def test_repeated_accept_is_a_noop_for_current_attempt(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                sim = simulation('message_duplication', mode, ('idempotency',))
                attempt = sim.guard.attempts[1] = Assignment(1, 1, 'W3', phase='accepted',
                                                              sent_at=3, started_at=4, due=20)
                sim.guard.current[1] = 1
                sim.receive_c(Message(13, 'W3', 'C', 'TASK_ACCEPT', 1, {'attempt': 1, 'started_at': 5}, 5))
                self.assertEqual((attempt.started_at, attempt.due), (4, 20))
                self.assertEqual(sim.guard.stats['ignored_duplicate_operations'], 1)
                self.assertFalse(sim.c_outbox)

    def test_controls_with_constrained_budget_do_not_recover_or_sanction(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                result = simulation('false_report', mode, PROTECTIONS, coordinator_capacity=1).run(1000)
                m = result.metrics()
                self.assertEqual(m['run_status'], 'completed')
                self.assertEqual(m['unique_delivered'], 5)
                for key in ('collection_timeouts', 'offer_timeouts', 'completion_timeouts',
                            'reassignments_after_failure', 'contradictory_reports', 'sanctions_applied',
                            'resource_violations', 'reservations_open', 'open_delivery_obligations'):
                    self.assertEqual(m[key], 0, key)

    def test_completion_loss_retries_without_recomputation(self):
        for mode in MODES:
            for protections in (('reliable_delivery',), ('recovery', 'reliable_delivery')):
                with self.subTest(mode=mode, protections=protections):
                    result = simulation('message_loss', mode, protections, 'message_loss').run(120)
                    m = result.metrics()
                    self.assertEqual(result.starts[1], result.completions[1])
                    self.assertEqual(result.starts[1], 1)
                    self.assertEqual(m['unique_delivered'], 3)
                    self.assertEqual(m['delivery_retransmissions'], 1)
                    self.assertEqual(m['completion_timeouts'], 0)
                    self.assertEqual(m['open_delivery_obligations'], 0)
                    messages = [msg for msg in result.messages if msg.type == 'TASK_COMPLETE' and msg.task_id == 1]
                    self.assertEqual(len(messages), 2)
                    self.assertEqual(messages[0].payload['attempt'], messages[1].payload['attempt'])

    def test_lost_ack_for_last_result_extends_stop_and_is_acknowledged_again(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                fault = FaultPlan('ack_loss', task_id=3)
                result = simulation('message_loss', mode, ('reliable_delivery',), fault).run(120)
                m = result.metrics()
                self.assertEqual(m['lost_messages'], 1)
                self.assertEqual(m['delivery_retransmissions'], 1)
                self.assertEqual(m['delivery_acks_sent'], 4)
                self.assertEqual(m['open_delivery_obligations'], 0)
                self.assertGreater(m['stop_tick'], m['last_result_at'])
                self.assertEqual(result.deliveries[3], 1)
                self.assertEqual(len(result.observation.coordinator_completions[3]), 1)

    def test_ack_retry_budget_is_finite(self):
        sim = simulation('message_loss', 'central', ('reliable_delivery',))
        ordinary = sim.faults.delivery

        def drop_acks(now, msg):
            if msg.type == 'TASK_COMPLETE_ACK' and msg.task_id == 1:
                return 'dropped'
            return ordinary(now, msg)

        with patch.object(sim.faults, 'delivery', drop_acks):
            result = sim.run(120)
        metrics = result.metrics()
        self.assertEqual(metrics['delivery_limits_exhausted'], 1)
        self.assertEqual(metrics['delivery_retransmissions'], 2)
        self.assertEqual(result.deliveries[1], 1)
        self.assertEqual(metrics['open_delivery_obligations'], 0)

    def test_validation_uses_reported_attempt_resources_with_or_without_reservation(self):
        for mode in MODES:
            for reservation in (False, True):
                with self.subTest(mode=mode, reservation=reservation):
                    specs = reliability_workload('false_report')
                    result = Simulation(specs, mode, policy='aging', aging_alpha=0.1,
                                        reservation=reservation, fault_plan=FaultPlan('false_report'),
                                        protections=('validation',)).run(120)
                    m = result.metrics()
                    self.assertGreater(m['contradictory_reports'], 0)
                    self.assertGreater(m['sanctions_applied'], 0)
                    self.assertEqual(m['offer_resource_rejections'], 0 if reservation else 1)
                    self.assertEqual(m['unique_delivered'], 5)
                    self.assertEqual(m['resource_violations'], 0)

    def test_idempotency_covers_offer_completion_and_result_in_both_protocols(self):
        for mode in MODES:
            clean = simulation('message_duplication', mode, ('idempotency',)).run(120)
            for kind in ('TASK_OFFER', 'TASK_COMPLETE', 'TASK_RESULT'):
                with self.subTest(mode=mode, kind=kind):
                    result = simulation('message_duplication', mode, ('idempotency',),
                                        FaultPlan('message_duplication', duplicate_type=kind)).run(120)
                    m = result.metrics()
                    self.assertEqual(result.observation.start_ticks, clean.observation.start_ticks)
                    self.assertEqual(result.observation.completion_ticks, clean.observation.completion_ticks)
                    self.assertEqual(result.observation.result_ticks, clean.observation.result_ticks)
                    self.assertEqual(m['duplicate_deliveries'], 1)
                    self.assertEqual(m['ignored_duplicate_operations'], 1)
                    self.assertEqual(m['reservations_open'], 0)
                    self.assertEqual(m['resource_violations'], 0)

    def test_recovery_limits_rounds_when_no_remaining_worker_can_run_task(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                specs = [TaskSpec(1, 9, 12, 12, 2, 42, 0)]
                sim = Simulation(specs, mode, protections=('recovery',),
                                 fault_plan=FaultPlan('worker_crash'), reservation=True)
                result = sim.run(120)
                m = result.metrics()
                self.assertEqual(m['stop_reason'], 'terminal_task_failure')
                self.assertEqual(result.observation.protection['round_counts'], {1: MAX_ROUNDS})
                self.assertEqual(m['terminal_failed_tasks'], 1)
                self.assertIsNone(m['makespan'])
                self.assertEqual(m['reservations_open'], 0)
                self.assertEqual(m['rounds_open'], 0)

    def test_healthy_prescribed_controls_have_no_failure_indicators(self):
        for mode in MODES:
            for scenario in FAULTS:
                with self.subTest(mode=mode, scenario=scenario):
                    m = simulation(scenario, mode, PROTECTIONS).run(120).metrics()
                    self.assertEqual(m['arrived'], m['unique_delivered'])
                    for key in ('collection_timeouts', 'offer_timeouts', 'completion_timeouts',
                                'probe_timeouts', 'sanctions_applied', 'recovered_tasks',
                                'open_delivery_obligations', 'open_assignments', 'reservations_open'):
                        self.assertEqual(m[key], 0, key)
