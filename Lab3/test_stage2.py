import unittest
from fractions import Fraction
from unittest.mock import patch

from agents import Coordinator, Worker
from models import Message, Task, TaskSpec, WorkerSpec
from reservations import ReservationBook
from scenarios import SCENARIOS, conflict_workload
from simulation import Simulation


MODES = ('central', 'cnp')


def task(task_id, cpu=4, ram=8, priority=1, arrival=0):
    return Task(task_id, cpu, ram, 10, priority, 100, arrival)


class AgingTests(unittest.TestCase):
    def test_priority_grows_with_wait(self):
        coordinator = Coordinator('central', 'aging')
        waiting = task(1, priority=2, arrival=3)
        self.assertEqual(coordinator.effective_priority(waiting, 3), 2)
        self.assertEqual(coordinator.effective_priority(waiting, 6), Fraction('2.6'))

    def test_zero_alpha_matches_static(self):
        for mode in MODES:
            for scenario in SCENARIOS:
                with self.subTest(mode=mode, scenario=scenario):
                    specs = conflict_workload(scenario)
                    static = Simulation(specs, mode).run()
                    aging = Simulation(specs, mode, policy='aging', aging_alpha=0).run()
                    self.assertEqual(aging.metrics(), static.metrics())
                    self.assertEqual(aging.tasks, static.tasks)
                    self.assertEqual(aging.messages, static.messages)

    def test_older_task_precedes_newer_high_priority_and_wins_ties(self):
        coordinator = Coordinator('central', 'aging')
        tasks = {1: task(1, priority=1), 2: task(2, priority=3, arrival=12),
                 3: task(3, priority=3, arrival=10)}
        coordinator.pending = [2, 3, 1]
        self.assertGreater(coordinator.effective_priority(tasks[1], 12),
                           coordinator.effective_priority(tasks[2], 12))
        self.assertEqual(coordinator.effective_priority(tasks[1], 12),
                         coordinator.effective_priority(tasks[3], 12))
        self.assertEqual(coordinator.order(tasks, 12), [1, 3, 2])

    def test_priority_is_preserved_and_retry_uses_original_arrival(self):
        specs = conflict_workload('contention')
        for mode in MODES:
            with self.subTest(mode=mode):
                result = Simulation(specs, mode, policy='aging').run()
                by_id = {spec.id: spec for spec in specs}
                self.assertTrue(all(t.priority == by_id[t.id].priority for t in result.tasks))
                retries = [event.split() for event in result.events if 'RETRY_STARTED' in event]
                self.assertTrue(retries)
                for tick, _, tid, priority, wait, effective in retries:
                    spec = by_id[int(tid.split('=')[1])]
                    elapsed = int(tick.split('=')[1]) - spec.arrival
                    self.assertEqual(int(wait.split('=')[1]), elapsed)
                    self.assertEqual(int(priority.split('=')[1]), spec.priority)
                    self.assertEqual(Fraction(effective.split('=')[1]),
                                     spec.priority + Fraction('0.2') * elapsed)

    def test_rejects_invalid_alpha(self):
        for value in (-0.1, float('nan'), float('inf'), float('-inf')):
            with self.subTest(value=value), self.assertRaises(ValueError):
                Coordinator('central', 'aging', value)


class ReservationTests(unittest.TestCase):
    def test_parallel_reservations_check_cpu_and_ram(self):
        for mode in MODES:
            for cpu, ram in ((3, 2), (2, 6)):
                with self.subTest(mode=mode, cpu=cpu, ram=ram):
                    specs = [TaskSpec(i, cpu, ram, 12, 2, 100, 0) for i in range(1, 5)]
                    workers = (WorkerSpec('W1', 4, 8),)
                    settings = dict(workers=workers, coordinator_capacity=100)
                    baseline = Simulation(specs, mode, **settings).run().metrics()
                    protected = Simulation(specs, mode, reservation=True, **settings).run()
                    metrics = protected.metrics()
                    self.assertGreater(baseline['offer_resource_rejections'], 0)
                    self.assertEqual(metrics['offer_resource_rejections'], 0)
                    self.assertEqual(metrics['resource_violations'], 0)
                    self.assertEqual(metrics['max_parallel_negotiations'], 4)
                    self.assertGreater(metrics['reservation_deferred_rounds'], 0)
                    self.assertTrue(any('reason=pending_reservations' in line for line in protected.events))

    def test_rejected_offer_releases_its_reservation_before_retry(self):
        accept = Worker.accept
        specs = [TaskSpec(1, 9, 12, 4, 2, 50, 0)]
        for mode in MODES:
            with self.subTest(mode=mode):
                attempts = []

                def reject_first(worker, job, now, attempt):
                    attempts.append(attempt)
                    return len(attempts) > 1 and accept(worker, job, now, attempt)

                with patch.object(Worker, 'accept', reject_first):
                    result = Simulation(specs, mode, reservation=True).run()
                self.assertEqual(len(set(attempts)), 2)
                self.assertEqual(result.offer_resource_rejections, 1)
                self.assertEqual(result.reservation_stats.reservations_created, 2)
                self.assertEqual(result.reservation_stats.reservations_released, 2)
                self.assertEqual(result.reservation_stats.reservations_open, 0)
                self.assertEqual(result.deliveries, {1: 1})
                self.assertTrue(any('RESERVATION_RELEASED attempt=1' in line and 'reason=rejected' in line
                                    for line in result.events))

    def test_snapshot_counts_an_attempt_once_before_and_after_ack(self):
        book = ReservationBook()
        log = []
        book.observe(self.snapshot(1, 'STATUS_RESPONSE', ()))
        attempt = book.create(task(1), 'W1', log.append)
        another_task = task(2)
        book.observe(self.snapshot(2, 'PROPOSAL', (attempt,), used_cpu=4, used_ram=8))
        self.assertEqual(book.select(another_task, ['W1'], log.append), 'W1')
        book.observe(self.snapshot(3, 'TASK_ACCEPT', (attempt,), used_cpu=4, used_ram=8))
        book.release(attempt, True, log.append)
        self.assertEqual(book.select(another_task, ['W1'], log.append), 'W1')

    def test_stale_snapshot_cannot_hide_accepted_assignment(self):
        book = ReservationBook()
        log = []
        book.observe(self.snapshot(1, 'STATUS_RESPONSE', ()))
        attempt = book.create(task(1), 'W1', log.append)
        book.observe(self.snapshot(3, 'TASK_ACCEPT', (attempt,), used_cpu=4, used_ram=8))
        book.release(attempt, True, log.append)
        book.observe(self.snapshot(2, 'STATUS_RESPONSE', ()))
        self.assertIsNone(book.select(task(2, cpu=5, ram=8), ['W1'], log.append))
        self.assertIn('snapshot=3', log[-1])
        book.observe(self.snapshot(4, 'TASK_COMPLETE', ()))
        self.assertEqual(book.select(task(2, cpu=5, ram=8), ['W1'], log.append), 'W1')

    @staticmethod
    def snapshot(message_id, kind, attempts, used_cpu=0, used_ram=0):
        return Message(message_id, 'W1', 'C', kind, 1, {
            'cpu': 8, 'ram': 16, 'cpu_used': used_cpu, 'ram_used': used_ram,
            'running_attempts': attempts,
        }, 0)

    def test_alternative_candidate_can_run_while_best_is_reserved(self):
        specs = [TaskSpec(i, 3, 6, 10, 2, 50, 0) for i in (1, 2)]
        workers = (WorkerSpec('W1', 4, 8), WorkerSpec('W2', 4, 8))
        for mode in MODES:
            with self.subTest(mode=mode):
                result = Simulation(specs, mode, workers=workers, coordinator_capacity=100,
                                    reservation=True).run()
                self.assertEqual(result.reservation_stats.reservation_alternatives, 1)
                self.assertEqual(result.reservation_stats.reservation_deferred_rounds, 0)
                first, second = result.tasks
                self.assertEqual((first.assigned_to, second.assigned_to), ('W1', 'W2'))
                self.assertLess(second.started_at, first.finished_at)

    def test_aging_and_reservation_preserve_execution_and_close_reservations(self):
        for scenario in SCENARIOS:
            specs = conflict_workload(scenario)
            once = {spec.id: 1 for spec in specs}
            for mode in MODES:
                with self.subTest(scenario=scenario, mode=mode):
                    sim = Simulation(specs, mode, policy='aging', reservation=True)
                    result = sim.run()
                    for counts in (result.starts, result.completions, result.deliveries):
                        self.assertEqual(counts, once)
                    metrics = result.metrics()
                    for key in ('resource_violations', 'missing_tasks', 'duplicate_tasks', 'reservations_open'):
                        self.assertEqual(metrics[key], 0)
                    self.assertEqual(metrics['reservations_created'], metrics['reservations_released'])
                    self.assertFalse(sim.reservations.pending)
