import unittest

from agents import Coordinator
from models import Task, TaskSpec
from scenarios import SCENARIOS, conflict_workload
from simulation import Simulation


class ConflictTests(unittest.TestCase):
    def test_fifo_and_static_queue_order(self):
        tasks = {
            task.id: task for task in (
                Task(4, 1, 2, 5, 3, 50, 2),
                Task(3, 1, 2, 5, 3, 50, 1),
                Task(2, 1, 2, 5, 3, 50, 1),
                Task(1, 1, 2, 5, 1, 50, 0),
            )
        }
        for policy, expected in (('fifo', [1, 2, 3, 4]), ('static', [2, 3, 4, 1])):
            with self.subTest(policy=policy):
                coordinator = Coordinator('central', policy)
                coordinator.pending = list(tasks)
                self.assertEqual(coordinator.order(tasks), expected)

    def test_policy_changes_first_negotiation(self):
        specs = [TaskSpec(1, 1, 2, 5, 1, 40, 0), TaskSpec(2, 1, 2, 5, 3, 40, 0)]
        for mode, solicitation in (('central', 'STATUS_REQUEST'), ('cnp', 'CFP')):
            for policy, first in (('fifo', 1), ('static', 2)):
                with self.subTest(mode=mode, policy=policy):
                    result = Simulation(specs, mode, policy=policy, max_negotiations=1).run()
                    requests = [message.task_id for message in result.messages
                                if message.type == solicitation]
                    self.assertEqual(requests[:4], [first] * 4)

    def test_later_high_priority_does_not_preempt(self):
        specs = [TaskSpec(1, 9, 12, 16, 1, 50, 0), TaskSpec(2, 9, 12, 5, 3, 50, 2)]
        result = Simulation(specs, 'central', max_negotiations=1).run()
        low, high = result.tasks
        self.assertLess(low.started_at, high.started_at)
        self.assertEqual(low.finished_at, low.started_at + low.duration)
        self.assertGreaterEqual(high.started_at, low.finished_at)
        self.assertEqual(result.starts, {1: 1, 2: 1})

    def test_scenarios_are_repeatable_and_complete(self):
        for scenario in SCENARIOS:
            for mode in ('central', 'cnp'):
                for policy in ('fifo', 'static'):
                    with self.subTest(scenario=scenario, mode=mode, policy=policy):
                        specs = conflict_workload(scenario)
                        repeated_specs = conflict_workload(scenario)
                        self.assertEqual(specs, repeated_specs)
                        sim = Simulation(specs, mode, policy=policy)
                        result = sim.run()
                        repeat = Simulation(repeated_specs, mode, policy=policy).run()
                        metrics = result.metrics()
                        self.assertEqual(metrics, repeat.metrics())
                        self.assertEqual(result.tasks, repeat.tasks)
                        self.assertEqual(result.events, repeat.events)
                        self.assertEqual(result.messages, repeat.messages)
                        self.assertEqual(set(sim.client.results), {spec.id for spec in specs})
                        expected_counts = {spec.id: 1 for spec in specs}
                        for counts in (result.starts, result.completions, result.deliveries):
                            self.assertEqual(counts, expected_counts)
                        for key in ('resource_violations', 'missing_tasks', 'duplicate_tasks'):
                            self.assertEqual(metrics[key], 0)

    def test_contention_rejects_offers_after_valid_worker_response(self):
        specs = conflict_workload('contention')
        for mode, reply in (('central', 'STATUS_RESPONSE'), ('cnp', 'PROPOSAL')):
            with self.subTest(mode=mode):
                result = Simulation(specs, mode, coordinator_capacity=100).run()
                rejects = [m for m in result.messages if m.type == 'TASK_REJECT'
                           and m.payload['reason'] == 'resources_changed']
                self.assertGreater(len(rejects), 0)
                first_reject = rejects[0]
                response = next(m for m in result.messages if m.type == reply
                                and m.sender == first_reject.sender and m.task_id == first_reject.task_id)
                self.assertLess(response.time, first_reject.time)
                self.assertTrue(any(m.type == 'TASK_START' and m.sender == first_reject.sender
                                    and m.task_id != first_reject.task_id
                                    and response.time < m.time <= first_reject.time
                                    for m in result.messages))
                self.assertEqual(result.offer_resource_rejections, len(rejects))
                self.assertGreater(result.initial_resource_rejections, 0)
                self.assertEqual(result.retry_rounds,
                                 sum('RETRY_STARTED' in line for line in result.events))
                serial = Simulation(specs, mode, coordinator_capacity=100, max_negotiations=1).run()
                self.assertEqual(serial.offer_resource_rejections, 0)

    def test_starvation_exposes_low_priority_wait_and_empty_class(self):
        specs = conflict_workload('starvation')
        fifo = Simulation(specs, 'central', policy='fifo').run().metrics()
        static = Simulation(specs, 'central').run().metrics()
        self.assertGreater(static['avg_wait_p1'], fifo['avg_wait_p1'])
        self.assertLess(static['avg_wait_p3'], fifo['avg_wait_p3'])
        self.assertEqual(static['tasks_p2'], 0)
        for key in ('avg_wait_p2', 'max_wait_p2', 'deadline_met_share_p2'):
            self.assertIsNone(static[key])


if __name__ == '__main__':
    unittest.main()
