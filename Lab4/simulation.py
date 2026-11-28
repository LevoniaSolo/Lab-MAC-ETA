from collections import Counter, defaultdict, deque
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from agents import DEFAULT_AGING_ALPHA, Client, Coordinator, Worker, score
from faults import FaultInjector, FaultPlan
from models import DEFAULT_WORKERS, Message, Task, TaskSpec, TaskStatus, WorkerSpec
from protections import (MAX_RETRANSMISSIONS, MAX_ROUNDS, Assignment, CoordinatorProtection,
                         Delivery, Execution)
from reservations import ReservationBook, ReservationStats

COORD_TYPES = {'STATUS_REQUEST', 'STATUS_RESPONSE', 'CFP', 'PROPOSAL',
               'PROPOSAL_REJECT', 'TASK_OFFER', 'TASK_ACCEPT', 'TASK_REJECT'}


@dataclass
class Observation:
    stop_reason: str = 'all_results_received'
    last_result_at: int | None = None
    coordinator_arrivals: dict[int, int] = field(default_factory=dict)
    coordinator_accepts: dict[int, int] = field(default_factory=dict)
    coordinator_completions: dict[int, list[int]] = field(default_factory=dict)
    start_ticks: dict[int, list[int]] = field(default_factory=dict)
    completion_ticks: dict[int, list[int]] = field(default_factory=dict)
    result_ticks: dict[int, list[int]] = field(default_factory=dict)
    fault_events: list[dict] = field(default_factory=list)
    transport: list[dict] = field(default_factory=list)
    lost_tasks: dict[int, int] = field(default_factory=dict)
    offline_workers: list[str] = field(default_factory=list)
    rounds: dict[int, dict] = field(default_factory=dict)
    reservations: dict[int, dict] = field(default_factory=dict)
    pending: list[int] = field(default_factory=list)
    coordinator_inbox: list[int] = field(default_factory=list)
    coordinator_outbox: list[dict] = field(default_factory=list)
    in_transit: list[dict] = field(default_factory=list)
    protection: dict = field(default_factory=dict)


@dataclass
class RunResult:
    mode: str
    tasks: list[Task]
    messages: list[Message]
    events: list[str]
    cpu_utilization: float
    ram_utilization: float
    finish_time: int
    coordination_ticks: int
    max_parallel_negotiations: int
    initial_resource_rejections: int = 0
    offer_resource_rejections: int = 0
    retry_rounds: int = 0
    resource_violations: int = 0
    starts: Counter[int] = field(default_factory=Counter)
    completions: Counter[int] = field(default_factory=Counter)
    deliveries: Counter[int] = field(default_factory=Counter)
    reservation_stats: ReservationStats = field(default_factory=ReservationStats)
    observation: Observation = field(default_factory=Observation)

    def metrics(self) -> dict:
        obs = self.observation
        arrived = [t for t in self.tasks if t.arrival <= self.finish_time]
        done = [t for t in arrived if self.completions[t.id]]
        wait = {t.id: obs.start_ticks[t.id][0] - t.arrival for t in done}
        deadline_met = sum(t.finished_at <= t.deadline for t in done)
        counts = (self.starts, self.completions, self.deliveries)
        delivered = sum(self.deliveries[t.id] > 0 for t in arrived)
        complete = obs.stop_reason == 'all_results_received'
        coordination_samples = len(done) if complete else len(obs.coordinator_accepts)
        metrics = {
            'mode': self.mode,
            'completed': len(done),
            'total': len(self.tasks),
            'makespan': (obs.last_result_at if self.tasks else 0) if complete else None,
            'avg_wait': round(sum(wait.values()) / len(done), 3) if done else (0 if complete else None),
            'avg_response': round(sum(t.finished_at - t.arrival for t in done) / len(done), 3) if done else (0 if complete else None),
            'messages_total': len(self.messages),
            'messages_coordination': sum(m.type in COORD_TYPES for m in self.messages),
            'coordination_ticks': self.coordination_ticks,
            'avg_coordination_ticks': (round(self.coordination_ticks / coordination_samples, 3)
                                       if coordination_samples else (0 if complete else None)),
            'max_parallel_negotiations': self.max_parallel_negotiations,
            'cpu_utilization': round(self.cpu_utilization, 4),
            'ram_utilization': round(self.ram_utilization, 4),
            'deadline_met': deadline_met,
            'max_wait': max(wait.values(), default=None),
            'deadline_met_share': round(deadline_met / len(arrived), 4) if arrived else None,
            'initial_resource_rejections': self.initial_resource_rejections,
            'offer_resource_rejections': self.offer_resource_rejections,
            'retry_rounds': self.retry_rounds,
            'resource_violations': self.resource_violations,
            'missing_tasks': sum(any(c[t.id] == 0 for c in counts) for t in arrived),
            'duplicate_tasks': sum(any(c[t.id] > 1 for c in counts) for t in arrived),
            **vars(self.reservation_stats),
            'run_status': ('completed' if complete else
                           'failed' if obs.stop_reason == 'terminal_task_failure' else 'horizon_reached'),
            'stop_reason': obs.stop_reason,
            'stop_tick': self.finish_time,
            'last_result_at': obs.last_result_at,
            'arrived': len(arrived),
            'unique_started': sum(self.starts[t.id] > 0 for t in arrived),
            'unique_delivered': delivered,
            'lost_on_crash': len(obs.lost_tasks),
            'unfinished_computations': len(arrived) - len(done),
            'without_client_result': len(arrived) - delivered,
            'completed_undelivered': sum(self.deliveries[t.id] == 0 for t in done),
            'repeat_starts': sum(count - 1 for count in self.starts.values()),
            'repeat_completions': sum(count - 1 for count in self.completions.values()),
            'repeat_result_processing': sum(count - 1 for count in self.deliveries.values()),
            'fault_events': len(obs.fault_events),
            'lost_messages': sum(row['delivery'] == 'dropped' for row in obs.transport),
            'duplicate_deliveries': sum(row['delivery'] == 'duplicate' for row in obs.transport),
            'unhandled_on_offline_worker': sum(row['delivery'] == 'worker_unavailable' for row in obs.transport),
            'rounds_open': len(obs.rounds),
            **obs.protection.get('metrics', {}),
        }
        priorities = {1, 2, 3} | {t.priority for t in self.tasks}
        for priority in sorted(priorities):
            group = [t for t in self.tasks if t.priority == priority]
            finished = [t for t in group if self.completions[t.id]]
            seen = sum(t.arrival <= self.finish_time for t in group)
            waits = [wait[t.id] for t in finished]
            met = sum(t.finished_at <= t.deadline for t in finished)
            metrics[f'tasks_p{priority}'] = len(group)
            metrics[f'avg_wait_p{priority}'] = round(sum(waits) / len(waits), 3) if waits else None
            metrics[f'max_wait_p{priority}'] = max(waits, default=None)
            metrics[f'deadline_met_share_p{priority}'] = round(met / seen, 4) if seen else None
        return metrics


class Simulation:
    def __init__(self, specs: list[TaskSpec], mode: str,
                 workers: tuple[WorkerSpec, ...] = DEFAULT_WORKERS,
                 verbose: bool = False, coordinator_capacity: int = 5,
                 max_negotiations: int = 4, policy: str = 'static',
                 aging_alpha: float = DEFAULT_AGING_ALPHA, reservation: bool = False,
                 fault_plan: FaultPlan = FaultPlan(), protections=()):
        if coordinator_capacity < 1 or max_negotiations < 1:
            raise ValueError('Capacity and parallel negotiations must be positive')
        self.tasks = {s.id: Task(**vars(s)) for s in specs}
        if len(self.tasks) != len(specs):
            raise ValueError('Task IDs must be unique')
        if any(s.arrival < 0 or s.duration <= 0 or s.cpu <= 0 or s.ram <= 0 for s in specs):
            raise ValueError('Invalid task parameters')
        self.workers = {s.id: Worker(s) for s in workers}
        if len(self.workers) != len(workers) or not workers:
            raise ValueError('Workers must be nonempty and have unique IDs')
        for t in self.tasks.values():
            if not any(t.cpu <= w.cpu and t.ram <= w.ram for w in self.workers.values()):
                raise ValueError(f'Task {t.id} cannot fit any worker even when idle')
        self.client = Client()
        self.coordinator = Coordinator(mode, policy, aging_alpha)
        self.reservations = ReservationBook() if reservation else None
        if fault_plan.kind in ('worker_crash', 'false_report') and fault_plan.worker not in self.workers:
            raise ValueError('Fault target worker is not in the cluster')
        self.faults = FaultInjector(fault_plan)
        self.observation = Observation()
        self.options = frozenset(protections)
        self.specs = {spec.id: spec for spec in specs}
        self.guard = (CoordinatorProtection(self.options, workers, self.specs,
                                            coordinator_capacity, max_negotiations)
                      if self.options else None)
        self.executions: dict[tuple[str, int], Execution] = {}
        self.seen_offers: set[tuple[str, int]] = set()
        self.delivery_pending: dict[tuple[str, int], Delivery] = {}
        self.attempt_sequence = 0
        self.mode = mode
        self.verbose = verbose
        self.coordinator_capacity = coordinator_capacity
        self.max_negotiations = max_negotiations
        self.now = 0
        self.messages: list[Message] = []
        self.events: list[str] = []
        self.message_id = 0
        self.cpu_area = 0
        self.ram_area = 0
        self.coordination_ticks = 0
        self.peak_negotiations = 0
        self.arrivals = defaultdict(list)
        for s in specs:
            self.arrivals[s.arrival].append(s.id)
        self.transit: dict[int, list[Message]] = defaultdict(list)
        self.c_inbox: deque[Message] = deque()
        self.c_outbox: deque[tuple[str, str, int | None, dict]] = deque()
        self.rounds: dict[int, dict] = {}
        self.retry_after: dict[int, int] = {}
        self.first_solicitation: dict[int, int] = {}
        self.initial_resource_rejections = 0
        self.offer_resource_rejections = 0
        self.retry_rounds = 0
        self.resource_violations = 0
        self.starts: Counter[int] = Counter()
        self.completions: Counter[int] = Counter()
        self.deliveries: Counter[int] = Counter()

    def log(self, line: str) -> None:
        entry = f't={self.now:03d} {line}'
        self.events.append(entry)
        if self.verbose:
            print(entry)

    def send(self, sender: str, receiver: str, kind: str,
             task_id: int | None = None, **payload) -> None:
        self.message_id += 1
        msg = Message(self.message_id, sender, receiver, kind, task_id, payload, self.now)
        msg = self.faults.outgoing(msg, self.workers.get(sender), self.tasks.get(task_id))
        self.messages.append(msg)
        self.transit[self.now + 1].append(msg)
        if self.guard and sender == 'C':
            self.record_dispatch(msg)
        if self.verbose:
            self.log(f'MSG {sender}->{receiver} {msg.type} task={task_id}')

    def queue_c(self, receiver: str, kind: str, task_id: int | None = None, **payload) -> None:
        self.c_outbox.append(('C', receiver, kind, task_id, payload))

    def log_rejection(self, stage: str, task: Task, worker: str, status: dict,
                      reason: str, action: str) -> None:
        self.log(f'{stage} task={task.id} worker={worker} reason={reason} '
                 f'available_cpu={status["cpu"] - status["cpu_used"]} '
                 f'available_ram={status["ram"] - status["ram_used"]} '
                 f'required_cpu={task.cpu} required_ram={task.ram} next={action}')

    def receive_worker(self, msg: Message) -> None:
        worker = self.workers[msg.receiver]
        task = Task(**vars(self.specs[msg.task_id])) if self.guard else self.tasks[msg.task_id]
        correlated = {'round_id': msg.payload['round_id']} if 'round_id' in msg.payload else {}
        use_snapshot = self.reservations or 'validation' in self.options
        if msg.type == 'STATUS_REQUEST':
            status = worker.snapshot() if use_snapshot else worker.status()
            self.send(worker.id, 'C', 'STATUS_RESPONSE', task.id, **status, **correlated)
        elif msg.type == 'CFP':
            bid = worker.proposal(task)
            snapshot = worker.snapshot() if use_snapshot else {}
            if bid is None:
                self.initial_resource_rejections += 1
                self.log_rejection('CFP_REJECTED', task, worker.id, worker.status(),
                                   'insufficient_resources', 'collect_responses')
                self.send(worker.id, 'C', 'TASK_REJECT', task.id, reason='insufficient_resources', **snapshot, **correlated)
            else:
                self.send(worker.id, 'C', 'PROPOSAL', task.id, load=bid[0], balance=bid[1], **snapshot, **correlated)
        elif msg.type == 'TASK_OFFER':
            attempt = msg.payload.get('attempt')
            key = (worker.id, attempt)
            if 'idempotency' in self.options:
                if key in self.seen_offers:
                    self.note_ignored(msg, 'duplicate')
                    return
                self.seen_offers.add(key)
            accepted = worker.accept(task, self.now, attempt)
            state = {'attempt': attempt, **worker.snapshot()} if use_snapshot else {}
            if self.guard:
                state.update(attempt=attempt, started_at=self.now)
            if accepted:
                if self.guard:
                    self.tasks[task.id] = task
                    execution = self.executions.setdefault(key, Execution(attempt, task.id, worker.id))
                    execution.starts.append(self.now)
                    execution.finished_at = None
                self.starts[task.id] += 1
                self.observation.start_ticks.setdefault(task.id, []).append(self.now)
                self.send(worker.id, 'C', 'TASK_ACCEPT', task.id, **state)
                self.send(worker.id, 'C', 'TASK_START', task.id, **({'attempt': attempt} if self.guard else {}))
                self.log(f'TASK {task.id} START on {worker.id} (CPU={task.cpu}, RAM={task.ram})')
            else:
                self.offer_resource_rejections += 1
                self.log_rejection('OFFER_REJECTED', task, worker.id, worker.status(),
                                   'resources_changed', 'send_rejection_to_coordinator')
                self.send(worker.id, 'C', 'TASK_REJECT', task.id, reason='resources_changed', **state)
        elif msg.type == 'ATTEMPT_QUERY':
            attempt = msg.payload['attempt']
            execution = self.executions.get((worker.id, attempt))
            phase = ('unknown' if execution is None else
                     'completed' if execution.finished_at is not None else 'running')
            details = {} if execution is None else {
                'started_at': execution.starts[-1], 'finished_at': execution.finished_at}
            self.send(worker.id, 'C', 'ATTEMPT_STATUS', task.id, attempt=attempt,
                      probe_seq=msg.payload['probe_seq'], phase=phase, **details, **worker.snapshot())
        elif msg.type == 'TASK_COMPLETE_ACK':
            attempt = msg.payload['attempt']
            if self.delivery_pending.pop((worker.id, attempt), None) is not None:
                self.log(f'DELIVERY_ACK_RECEIVED task={task.id} attempt={attempt} worker={worker.id}')
        elif msg.type == 'PROPOSAL_REJECT':
            pass
        else:
            raise ValueError(f'Unexpected worker message {msg.type}')

    def receive_c(self, msg: Message) -> None:
        tid = msg.task_id
        if self.guard and (msg.type in ('TASK_ACCEPT', 'TASK_COMPLETE', 'ATTEMPT_STATUS', 'TASK_START')
                           or (msg.type == 'TASK_REJECT' and 'attempt' in msg.payload)):
            self.receive_assignment(msg)
            return
        round_ = self.rounds.get(tid)
        report = msg.type in ('STATUS_RESPONSE', 'PROPOSAL', 'TASK_REJECT')
        if report and 'recovery' in self.options and (
                round_ is None or round_['phase'] != 'collect' or msg.payload.get('round_id') != round_['round_id']):
            self.note_ignored(msg, 'stale')
            return
        valid = (not report or 'validation' not in self.options or
                 self.guard.report_valid(msg, self.now, self.log))
        if self.reservations and valid and 'running_attempts' in msg.payload:
            self.reservations.observe(msg)
        if msg.type == 'NEW_TASK':
            self.observation.coordinator_arrivals[tid] = self.now
            self.coordinator.pending.append(tid)
            self.log(f'TASK {tid} ARRIVE')
        elif msg.type in ('STATUS_RESPONSE', 'PROPOSAL', 'TASK_REJECT'):
            round_ = self.rounds.get(tid)
            if round_ is None:
                return
            if msg.type == 'TASK_REJECT' and round_['phase'] == 'offered':
                if self.matches_offer(msg, round_):
                    if self.reservations:
                        self.reservations.release(round_['attempt'], False, self.log)
                    del self.rounds[tid]
                    self.retry_after[tid] = self.now + 2
                    self.log(f'RETRY_SCHEDULED task={tid} worker={msg.sender} '
                             f'reason={msg.payload["reason"]} eligible_at={self.retry_after[tid]}')
                return
            if round_['phase'] != 'collect' or msg.sender in round_['responses']:
                return
            if not valid:
                self.guard.stats['excluded_reports'] += 1
                bid = None
            elif msg.type == 'STATUS_RESPONSE':
                task = self.specs[tid] if self.guard else self.tasks[tid]
                p = msg.payload
                if p['cpu_used'] + task.cpu <= p['cpu'] and p['ram_used'] + task.ram <= p['ram']:
                    bid = score(p['cpu'], p['ram'], p['cpu_used'], p['ram_used'], task)
                else:
                    bid = None
                    self.initial_resource_rejections += 1
                    self.log_rejection('STATUS_INSUFFICIENT', task, msg.sender, p,
                                       'insufficient_resources', 'collect_responses')
            elif msg.type == 'PROPOSAL':
                bid = (msg.payload['load'], msg.payload['balance'])
            else:
                bid = None
            round_['responses'][msg.sender] = bid
        elif msg.type == 'TASK_ACCEPT':
            round_ = self.rounds.get(tid)
            if round_ and round_['phase'] == 'offered' and self.matches_offer(msg, round_):
                self.observation.coordinator_accepts[tid] = self.now
                if self.reservations:
                    self.reservations.release(round_['attempt'], True, self.log)
                self.coordinator.pending.remove(tid)
                self.coordination_ticks += self.now - self.first_solicitation.pop(tid)
                del self.rounds[tid]
        elif msg.type == 'TASK_START':
            pass
        elif msg.type == 'TASK_COMPLETE':
            self.observation.coordinator_completions.setdefault(tid, []).append(self.now)
            self.queue_c('G', 'TASK_RESULT', tid, result='SUCCESS', worker=msg.sender,
                         finished_at=msg.payload['finished_at'])
        else:
            raise ValueError(f'Unexpected coordinator message {msg.type}')

    def matches_offer(self, msg: Message, round_: dict) -> bool:
        return msg.sender == round_['winner'] and msg.payload.get('attempt') == round_.get('attempt')

    def note_ignored(self, msg: Message, reason: str) -> None:
        key = 'ignored_duplicate_operations' if reason == 'duplicate' else 'ignored_stale_attempt_messages'
        self.guard.stats[key] += 1
        self.log(f'PROTECTION_IGNORED reason={reason} type={msg.type} task={msg.task_id} '
                 f'attempt={msg.payload.get("attempt")} message={msg.id}')

    def record_dispatch(self, msg: Message) -> None:
        guard = self.guard
        if msg.type in ('CFP', 'STATUS_REQUEST') and 'recovery' in self.options:
            active = self.rounds.get(msg.task_id)
            if active and active['round_id'] == msg.payload['round_id']:
                active['sent_to'].add(msg.receiver)
                if active['sent_to'] == active['expected']:
                    active['due'] = self.now + guard.window
        elif msg.type == 'TASK_OFFER':
            attempt = guard.attempts[msg.payload['attempt']]
            attempt.sent_at = self.now
            attempt.due = self.now + guard.window
            if attempt.task in guard.recovery_needed and attempt.task not in guard.reassigned:
                guard.reassigned.add(attempt.task)
                guard.stats['reassignments_after_failure'] += 1
                self.log(f'RECOVERY_REASSIGNED task={attempt.task} attempt={attempt.attempt} worker={attempt.worker}')
        elif msg.type == 'ATTEMPT_QUERY':
            attempt = guard.attempts[msg.payload['attempt']]
            attempt.probe_due = self.now + guard.window
        elif msg.type == 'TASK_COMPLETE_ACK':
            guard.stats['delivery_acks_sent'] += 1
            self.log(f'DELIVERY_ACK_SENT task={msg.task_id} attempt={msg.payload["attempt"]} worker={msg.receiver}')

    def close_reserve(self, attempt: Assignment, accepted: bool) -> None:
        if self.reservations and attempt.attempt in self.reservations.pending:
            self.reservations.release(attempt.attempt, accepted, self.log)

    def accept_assignment(self, attempt: Assignment, started_at: int) -> None:
        attempt.phase = 'accepted'
        attempt.started_at = started_at
        extra = self.guard.delivery_interval if 'reliable_delivery' in self.options else 0
        attempt.due = max(self.now, started_at + self.specs[attempt.task].duration) + self.guard.window + extra
        self.observation.coordinator_accepts[attempt.task] = self.now
        self.close_reserve(attempt, True)
        self.coordinator.pending.remove(attempt.task)
        self.coordination_ticks += self.now - self.first_solicitation.pop(attempt.task)
        del self.rounds[attempt.task]

    def finish_assignment(self, attempt: Assignment, finished_at: int) -> None:
        attempt.phase = 'completed'
        self.guard.finished[attempt.task] = attempt.attempt
        self.guard.current.pop(attempt.task)
        self.queue_result(attempt, finished_at)

    def queue_result(self, attempt: Assignment, finished_at: int) -> None:
        self.observation.coordinator_completions.setdefault(attempt.task, []).append(self.now)
        self.queue_c('G', 'TASK_RESULT', attempt.task, result='SUCCESS', worker=attempt.worker,
                     finished_at=finished_at, attempt=attempt.attempt)

    def abandon_assignment(self, attempt: Assignment, phase: str) -> None:
        attempt.phase = phase
        self.close_reserve(attempt, False)
        self.guard.current.pop(attempt.task)
        self.rounds.pop(attempt.task, None)
        if attempt.task not in self.coordinator.pending:
            self.coordinator.pending.append(attempt.task)
        self.retry_after[attempt.task] = self.now + 2
        self.log(f'RETRY_SCHEDULED task={attempt.task} worker={attempt.worker} reason={phase} '
                 f'eligible_at={self.retry_after[attempt.task]}')

    def receive_assignment(self, msg: Message) -> None:
        guard = self.guard
        tid, aid = msg.task_id, msg.payload.get('attempt')
        attempt = guard.attempts.get(aid)
        if attempt is None or attempt.task != tid or attempt.worker != msg.sender:
            self.note_ignored(msg, 'stale')
            return
        same_completed = guard.finished.get(tid) == aid
        if msg.type == 'TASK_COMPLETE' and 'reliable_delivery' in self.options:
            # ACK valid receipts even when their logical result was already handled or superseded.
            self.queue_c(msg.sender, 'TASK_COMPLETE_ACK', tid, attempt=aid)
        if tid in guard.failed:
            self.note_ignored(msg, 'stale')
            return
        if guard.current.get(tid) != aid:
            if (same_completed and msg.type == 'TASK_COMPLETE'
                    and not self.options & {'idempotency', 'reliable_delivery', 'recovery'}):
                self.queue_result(attempt, msg.payload['finished_at'])
                return
            self.note_ignored(msg, 'duplicate' if same_completed else 'stale')
            return
        if msg.type == 'ATTEMPT_STATUS' and (attempt.probe is None
                or msg.payload['probe_seq'] != attempt.probes_answered + 1):
            self.note_ignored(msg, 'stale')
            return
        if self.reservations and 'running_attempts' in msg.payload:
            self.reservations.observe(msg)
        if msg.type == 'TASK_ACCEPT':
            if attempt.phase == 'accepted':
                self.note_ignored(msg, 'duplicate')
                return
            self.accept_assignment(attempt, msg.payload['started_at'])
            attempt.probe = attempt.probe_due = None
        elif msg.type == 'TASK_REJECT':
            if attempt.phase != 'offered':
                self.note_ignored(msg, 'stale')
                return
            self.abandon_assignment(attempt, 'resources_changed')
        elif msg.type == 'TASK_COMPLETE':
            if attempt.phase == 'offered':
                self.accept_assignment(attempt, msg.payload['started_at'])
            self.finish_assignment(attempt, msg.payload['finished_at'])
        elif msg.type == 'ATTEMPT_STATUS':
            phase = msg.payload['phase']
            self.log(f'RECOVERY_STATUS task={tid} attempt={aid} worker={msg.sender} phase={phase}')
            attempt.probe = attempt.probe_due = None
            attempt.probes_answered += 1
            if phase == 'unknown':
                self.abandon_assignment(attempt, 'attempt_unknown_at_worker')
            else:
                if attempt.phase == 'offered':
                    self.accept_assignment(attempt, msg.payload['started_at'])
                if phase == 'completed':
                    self.finish_assignment(attempt, msg.payload['finished_at'])
                elif attempt.probes_answered >= 2:
                    self.fail_task(tid, 'worker_reports_running_after_two_probes')
                else:
                    attempt.due = self.now + guard.window

    def fail_task(self, tid: int, reason: str) -> None:
        self.guard.failed[tid] = reason
        self.first_solicitation.pop(tid, None)
        if tid in self.coordinator.pending:
            self.coordinator.pending.remove(tid)
        self.log(f'RECOVERY_TERMINAL_FAILURE task={tid} reason={reason}')

    def recovery_tick(self) -> None:
        guard = self.guard
        # Defer timers while potentially relevant messages are queued in C's own inbox.
        oldest = self.c_inbox[0].time + 1 if self.c_inbox else self.now + 1
        for tid, aid in list(guard.current.items()):
            if tid in guard.failed:
                continue
            attempt = guard.attempts[aid]
            if attempt.probe:
                due = attempt.probe_due
                if due is not None and self.now >= due and oldest > due:
                    guard.stats['probe_timeouts'] += 1
                    if attempt.worker not in guard.unavailable:
                        guard.unavailable[attempt.worker] = self.now
                        guard.stats['confirmed_unavailable'] += 1
                    guard.recovery_needed.add(tid)
                    self.log(f'RECOVERY_UNAVAILABLE task={tid} attempt={aid} worker={attempt.worker} '
                             'basis=unanswered_probe_in_bounded_model')
                    self.abandon_assignment(attempt, 'unavailable_after_probe')
                continue
            due = attempt.due
            if due is None or self.now < due or oldest <= due:
                continue
            timeout = 'offer' if attempt.phase == 'offered' else 'completion'
            guard.stats[f'{timeout}_timeouts'] += 1
            guard.stats['unavailability_suspicions'] += 1
            attempt.probe = timeout
            self.queue_c(attempt.worker, 'ATTEMPT_QUERY', tid, attempt=aid, probe_seq=attempt.probes_answered + 1)
            self.log(f'RECOVERY_TIMEOUT kind={timeout} task={tid} attempt={aid} worker={attempt.worker} due={due}')

    def advance_rounds(self) -> None:
        for tid, round_ in list(self.rounds.items()):
            if round_['phase'] != 'collect':
                continue
            if 'recovery' in self.options:
                if round_['expected'] - round_['responses'].keys():
                    due = round_.get('due')
                    oldest = self.c_inbox[0].time + 1 if self.c_inbox else self.now + 1
                    if due is None or self.now < due or oldest <= due:
                        continue
                    self.guard.stats['collection_timeouts'] += 1
                    missing = sorted(round_['expected'] - round_['responses'].keys())
                    self.log(f'RECOVERY_TIMEOUT kind=collection task={tid} missing={missing} due={due}')
            elif len(round_['responses']) < len(self.workers):
                continue
            choices = [(v[0], v[1], wid) for wid, v in round_['responses'].items() if v is not None]
            if self.guard:
                allowed = []
                for choice in choices:
                    wid = choice[2]
                    if self.now < self.guard.sanction_until.get(wid, 0):
                        self.guard.stats['excluded_reports'] += 1
                        self.log(f'VALIDATION_EXCLUDED worker={wid} task={tid} reason=sanction')
                    elif wid not in self.guard.unavailable:
                        allowed.append(choice)
                choices = allowed
            winner = None
            task = self.specs[tid] if self.guard else self.tasks[tid]
            if choices:
                if self.reservations:
                    winner = self.reservations.select(
                        task, [wid for _, _, wid in sorted(choices)], self.log)
                else:
                    winner = min(choices)[2]
            if winner is None:
                del self.rounds[tid]
                self.retry_after[tid] = self.now + 2
                reason = 'reservation_conflict' if choices else 'no_feasible_worker'
                self.log(f'RETRY_SCHEDULED task={tid} reason={reason} '
                         f'eligible_at={self.retry_after[tid]}')
                continue
            round_['winner'] = winner
            round_['phase'] = 'offered'
            payload = {}
            if self.reservations:
                attempt = self.reservations.create(task, winner, self.log)
                round_['attempt'] = attempt
                payload['attempt'] = attempt
            elif self.guard:
                self.attempt_sequence += 1
                attempt = self.attempt_sequence
                round_['attempt'] = attempt
                payload['attempt'] = attempt
            if self.guard:
                self.guard.attempts[attempt] = Assignment(attempt, tid, winner)
                self.guard.current[tid] = attempt
            # The winning offer is sent before the rejection notices.
            self.queue_c(winner, 'TASK_OFFER', tid, **payload)
            if self.mode == 'cnp':
                for wid, bid in round_['responses'].items():
                    if wid != winner and bid is not None:
                        self.queue_c(wid, 'PROPOSAL_REJECT', tid)

    def start_rounds(self) -> None:
        available = self.max_negotiations - len(self.rounds)
        if available <= 0:
            return
        for tid in self.coordinator.order(self.specs if self.guard else self.tasks, self.now):
            if available == 0:
                break
            if tid in self.rounds or self.retry_after.get(tid, 0) > self.now:
                continue
            if not self.guard and self.tasks[tid].status != TaskStatus.WAITING:
                continue
            task = self.specs[tid] if self.guard else self.tasks[tid]
            participants = self.guard.resources.keys() if self.guard else self.workers.keys()
            round_payload = {}
            if 'recovery' in self.options:
                if self.guard.round_counts[tid] >= MAX_ROUNDS or not (participants - self.guard.unavailable.keys()):
                    self.fail_task(tid, 'round_limit_or_no_reachable_worker')
                    continue
                participants = [wid for wid in participants if wid not in self.guard.unavailable]
                self.guard.round_counts[tid] += 1
                round_payload['round_id'] = self.guard.round_counts[tid]
            self.rounds[tid] = {'phase': 'collect', 'responses': {}, 'winner': None}
            if round_payload:
                self.rounds[tid].update(round_payload, expected=set(participants), sent_to=set())
            details = ''
            if self.coordinator.policy == 'aging':
                priority = self.coordinator.effective_priority(task, self.now)
                display_priority = Decimal(priority.numerator) / Decimal(priority.denominator)
                details = (f' priority={task.priority} wait={self.now - task.arrival}'
                           f' effective_priority={display_priority}')
            if (tid in self.first_solicitation or
                    ('recovery' in self.options and self.guard.round_counts[tid] > 1)):
                self.retry_rounds += 1
                self.log(f'RETRY_STARTED task={tid}{details}')
            else:
                self.log(f'ROUND_STARTED task={tid}{details}')
            self.first_solicitation.setdefault(tid, self.now)
            kind = 'STATUS_REQUEST' if self.mode == 'central' else 'CFP'
            for wid in participants:
                self.queue_c(wid, kind, tid, cpu=task.cpu, ram=task.ram, duration=task.duration, **round_payload)
            available -= 1
        self.peak_negotiations = max(self.peak_negotiations, len(self.rounds))

    def send_completion(self, worker, execution: Execution) -> None:
        snapshot = worker.snapshot() if self.reservations else {}
        self.send(worker.id, 'C', 'TASK_COMPLETE', execution.task, attempt=execution.attempt,
                  started_at=execution.starts[-1], finished_at=execution.finished_at, **snapshot)

    def retry_deliveries(self, worker) -> None:
        for key, delivery in list(self.delivery_pending.items()):
            if key[0] != worker.id or self.now < delivery.due:
                continue
            execution = self.executions[key]
            if delivery.retries >= MAX_RETRANSMISSIONS:
                del self.delivery_pending[key]
                self.guard.stats['delivery_limits_exhausted'] += 1
                self.log(f'DELIVERY_EXHAUSTED task={execution.task} attempt={execution.attempt} worker={worker.id}')
                continue
            delivery.retries += 1
            delivery.due = self.now + self.guard.delivery_interval
            self.guard.stats['delivery_retransmissions'] += 1
            self.log(f'DELIVERY_RETRANSMIT task={execution.task} attempt={execution.attempt} '
                     f'worker={worker.id} retry={delivery.retries}')
            self.send_completion(worker, execution)

    def record_protection(self) -> None:
        guard, obs = self.guard, self.observation
        detected, restored, service_restored = {}, {}, {}
        for event in self.faults.events:
            if event['kind'] != 'worker_crash':
                continue
            worker, tick = event['agent'], event['tick']
            if worker in guard.unavailable:
                detected[worker] = guard.unavailable[worker] - tick
            for tid in event['after']['lost_tasks']:
                if tid in guard.reassigned and tid in obs.result_ticks:
                    restored[tid] = obs.result_ticks[tid][0] - tick
            later = [ticks[0] for tid, ticks in obs.start_ticks.items() if self.specs[tid].arrival > tick]
            if later:
                service_restored[worker] = min(later) - tick
        transport_results = [row['tick'] for row in obs.transport
                             if row['type'] == 'TASK_RESULT' and row['delivery'] in ('delivered', 'duplicate')]
        stats = {
            **guard.stats, 'recovered_tasks': len(restored), 'terminal_failed_tasks': len(guard.failed),
            'recovery_starts': sum(e.task in guard.reassigned and e.task in self.faults.lost_tasks
                                   and e.starts[0] > self.faults.lost_tasks[e.task]
                                   for e in self.executions.values()),
            'erroneous_repeat_starts': sum(len(e.starts) - 1 for e in self.executions.values()),
            'physical_attempt_starts': sum(len(e.starts) for e in self.executions.values()),
            'physical_attempt_completions': sum(self.completions.values()),
            'logical_results': len(obs.result_ticks),
            'result_message_deliveries': len(transport_results),
            'last_transport_result_at': max(transport_results, default=None),
            'open_assignments': len(guard.current), 'open_delivery_obligations': len(self.delivery_pending),
            'detection_ticks': max(detected.values(), default=None),
            'task_recovery_ticks': max(restored.values(), default=None),
            'new_work_recovery_ticks': max(service_restored.values(), default=None),
        }
        obs.protection = {
            'enabled': sorted(self.options), 'window': guard.window, 'delivery_interval': guard.delivery_interval,
            'metrics': stats, 'assignments': [asdict(a) for a in guard.attempts.values()],
            'current': guard.current, 'failed': guard.failed, 'unavailable': guard.unavailable,
            'sanction_until': guard.sanction_until, 'round_counts': dict(guard.round_counts),
            'executions': [asdict(e) for e in self.executions.values()],
            'delivery_pending': [{'worker': worker, 'attempt': aid, **asdict(pending)}
                                 for (worker, aid), pending in self.delivery_pending.items()],
            'detection_by_worker': detected, 'recovery_by_task': restored, 'new_work_by_worker': service_restored,
        }

    def build_result(self, stop_reason: str) -> RunResult:
        obs = self.observation
        obs.stop_reason = stop_reason
        obs.fault_events = self.faults.events
        obs.lost_tasks = self.faults.lost_tasks
        obs.offline_workers = sorted(self.faults.offline)
        obs.rounds = {
            tid: {'phase': r['phase'], 'winner': r['winner'], 'attempt': r.get('attempt'),
                  'received_from': sorted(r['responses']),
                  'awaiting': sorted(r.get('expected', self.workers.keys()) - r['responses'].keys())}
            for tid, r in self.rounds.items()
        }
        if self.reservations:
            obs.reservations = {attempt: asdict(reservation)
                                for attempt, reservation in self.reservations.pending.items()}
        obs.pending = list(self.coordinator.pending)
        obs.coordinator_inbox = [msg.id for msg in self.c_inbox]
        obs.coordinator_outbox = [
            {'sender': sender, 'receiver': receiver, 'type': kind, 'task_id': tid, 'payload': payload}
            for sender, receiver, kind, tid, payload in self.c_outbox
        ]
        obs.in_transit = [{'delivery_tick': tick, **asdict(msg)}
                          for tick, messages in sorted(self.transit.items()) for msg in messages]
        if self.guard:
            self.record_protection()
        total_cpu = sum(w.cpu for w in self.workers.values())
        total_ram = sum(w.ram for w in self.workers.values())
        span = self.now + 1
        return RunResult(
            self.mode, list(self.tasks.values()), self.messages, self.events,
            self.cpu_area / (span * total_cpu), self.ram_area / (span * total_ram), self.now,
            self.coordination_ticks, self.peak_negotiations,
            initial_resource_rejections=self.initial_resource_rejections,
            offer_resource_rejections=self.offer_resource_rejections,
            retry_rounds=self.retry_rounds, resource_violations=self.resource_violations,
            starts=self.starts, completions=self.completions, deliveries=self.deliveries,
            reservation_stats=self.reservations.metrics() if self.reservations else ReservationStats(),
            observation=obs,
        )

    def run(self, max_ticks: int = 10000) -> RunResult:
        if max_ticks <= 0:
            raise ValueError('max_ticks must be positive')
        if not self.tasks:
            return self.build_result('all_results_received')
        last_arrival = max(t.arrival for t in self.tasks.values())
        for now in range(max_ticks):
            self.now = now
            self.faults.before_tick(now, self.workers)
            for worker in self.workers.values():
                if worker.id in self.faults.offline:
                    continue
                attempts = worker.running_attempts.copy() if self.guard else {}
                for task in worker.complete(now):
                    self.completions[task.id] += 1
                    self.observation.completion_ticks.setdefault(task.id, []).append(now)
                    snapshot = worker.snapshot() if self.reservations else {}
                    if self.guard:
                        key = (worker.id, attempts[task.id])
                        execution = self.executions[key]
                        execution.finished_at = now
                        self.send_completion(worker, execution)
                        if 'reliable_delivery' in self.options:
                            self.delivery_pending[key] = Delivery(now + self.guard.delivery_interval)
                    else:
                        self.send(worker.id, 'C', 'TASK_COMPLETE', task.id, finished_at=now, **snapshot)
                    self.log(f'TASK {task.id} COMPLETE on {worker.id}')
            for tid in self.arrivals[now]:
                self.send('G', 'C', 'NEW_TASK', tid)
            for msg in self.transit.pop(now, []):
                delivery = self.faults.delivery(now, msg)
                self.observation.transport.append({
                    'tick': now, 'message_id': msg.id, 'type': msg.type, 'task_id': msg.task_id,
                    'sender': msg.sender, 'receiver': msg.receiver, 'delivery': delivery,
                })
                if delivery not in ('delivered', 'duplicate'):
                    continue
                if msg.receiver == 'C':
                    self.c_inbox.append(msg)
                elif msg.receiver == 'G':
                    if self.options & {'idempotency', 'recovery', 'reliable_delivery'} and msg.task_id in self.client.results:
                        self.note_ignored(msg, 'duplicate')
                    else:
                        self.deliveries[msg.task_id] += 1
                        self.observation.result_ticks.setdefault(msg.task_id, []).append(now)
                        self.observation.last_result_at = now
                        self.client.receive(msg.task_id, {'status': 'COMPLETED',
                            'worker': msg.payload['worker'], 'finished_at': msg.payload['finished_at']})
                else:
                    self.receive_worker(msg)
                if self.faults.after_delivery(now, msg):
                    self.transit[now + 1].append(msg)
            if 'reliable_delivery' in self.options:
                for worker in self.workers.values():
                    if worker.id not in self.faults.offline:
                        self.retry_deliveries(worker)
            budget = self.coordinator_capacity
            inbound_first = (now % 2 == 0)
            while budget and (self.c_inbox or self.c_outbox):
                if (inbound_first and self.c_inbox) or not self.c_outbox:
                    self.receive_c(self.c_inbox.popleft())
                else:
                    sender, receiver, kind, tid, payload = self.c_outbox.popleft()
                    self.send(sender, receiver, kind, tid, **payload)
                budget -= 1
                inbound_first = not inbound_first
            if 'recovery' in self.options:
                self.recovery_tick()
            self.advance_rounds()
            self.start_rounds()
            while budget and self.c_outbox:
                sender, receiver, kind, tid, payload = self.c_outbox.popleft()
                self.send(sender, receiver, kind, tid, **payload)
                budget -= 1
            for worker in self.workers.values():
                if worker.id in self.faults.offline:
                    continue
                cpu_used, ram_used = worker.cpu_used, worker.ram_used
                self.cpu_area += cpu_used
                self.ram_area += ram_used
                if cpu_used > worker.cpu or ram_used > worker.ram:
                    self.resource_violations += 1
                    self.log(f'RESOURCE_VIOLATION worker={worker.id} cpu={cpu_used}/{worker.cpu} '
                             f'ram={ram_used}/{worker.ram}')
            if (now >= last_arrival and len(self.client.results) == len(self.tasks)
                    and not self.rounds and not self.coordinator.pending and not self.delivery_pending):
                return self.build_result('all_results_received')
            if (self.guard and self.guard.failed and now >= last_arrival
                    and len(self.client.results) + len(self.guard.failed) == len(self.tasks)
                    and not self.rounds and not self.coordinator.pending and not self.delivery_pending):
                return self.build_result('terminal_task_failure')
        return self.build_result('observation_limit')
