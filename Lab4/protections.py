"""Local bookkeeping for the optional reliability mechanisms."""

from collections import Counter
from dataclasses import dataclass, field
from math import ceil


PROTECTIONS = ('recovery', 'reliable_delivery', 'validation', 'idempotency')
MAX_ROUNDS = 8
MAX_RETRANSMISSIONS = 2
SANCTION_THRESHOLD = 2
SANCTION_TICKS = 14
COUNTERS = (
    'collection_timeouts', 'offer_timeouts', 'completion_timeouts', 'probe_timeouts',
    'unavailability_suspicions', 'confirmed_unavailable', 'reassignments_after_failure',
    'delivery_acks_sent', 'delivery_retransmissions', 'delivery_limits_exhausted',
    'contradictory_reports', 'suspicious_reports', 'excluded_reports', 'sanctions_applied',
    'ignored_duplicate_operations', 'ignored_stale_attempt_messages',
)


@dataclass
class Assignment:
    attempt: int
    task: int
    worker: str
    phase: str = 'offered'
    sent_at: int | None = None
    due: int | None = None
    started_at: int | None = None
    probe: str | None = None
    probe_due: int | None = None
    probes_answered: int = 0


@dataclass
class Execution:
    attempt: int
    task: int
    worker: str
    starts: list[int] = field(default_factory=list)
    finished_at: int | None = None


@dataclass
class Delivery:
    due: int
    retries: int = 0


class CoordinatorProtection:
    def __init__(self, enabled, workers, specs, capacity, parallel):
        self.enabled = frozenset(enabled)
        if self.enabled - set(PROTECTIONS):
            raise ValueError('Unknown protection')
        self.resources = {w.id: (w.cpu, w.ram) for w in workers}
        self.specs = specs
        self.window = 3 + ceil((parallel * (len(workers) + 2) + 2) / capacity)
        self.delivery_interval = self.window + 2
        self.stats = Counter(dict.fromkeys(COUNTERS, 0))
        self.attempts: dict[int, Assignment] = {}
        self.current: dict[int, int] = {}
        self.finished: dict[int, int] = {}
        self.failed: dict[int, str] = {}
        self.round_counts: Counter[int] = Counter()
        self.unavailable: dict[str, int] = {}
        self.recovery_needed: set[int] = set()
        self.reassigned: set[int] = set()
        self.contradictions: Counter[str] = Counter()
        self.sanction_until: dict[str, int] = {}
        self.report_versions: dict[str, int] = {}

    def report_valid(self, msg, now, log) -> bool:
        if msg.id <= self.report_versions.get(msg.sender, 0):
            return False
        self.report_versions[msg.sender] = msg.id
        p = msg.payload
        cpu, ram = self.resources[msg.sender]
        running = p.get('running_attempts')
        ids_well_formed = isinstance(running, (tuple, list)) and all(type(i) is int for i in running)
        known = [self.attempts.get(attempt) for attempt in running] if ids_well_formed else []
        correct_ids = (ids_well_formed and len(set(running)) == len(running)
                       and all(a and a.worker == msg.sender and a.sent_at is not None
                               and a.sent_at < msg.time for a in known))
        used_cpu, used_ram = p.get('cpu_used'), p.get('ram_used')
        bounded = (p.get('cpu') == cpu and p.get('ram') == ram
                   and type(used_cpu) is int and 0 <= used_cpu <= cpu
                   and type(used_ram) is int and 0 <= used_ram <= ram)
        scores_valid = (msg.type != 'PROPOSAL' or all(
            isinstance(p.get(key), (float, int)) and 0 <= p[key] <= 1 for key in ('load', 'balance')))
        if not bounded or not scores_valid or not correct_ids or (
                used_cpu < sum(self.specs[a.task].cpu for a in known)
                or used_ram < sum(self.specs[a.task].ram for a in known)):
            self.stats['contradictory_reports'] += 1
            self.contradictions[msg.sender] += 1
            log(f'VALIDATION_CONTRADICTION worker={msg.sender} task={msg.task_id} message={msg.id} '
                f'cpu_used={used_cpu} ram_used={used_ram} listed={list(running) if ids_well_formed else running}')
            if self.contradictions[msg.sender] >= SANCTION_THRESHOLD and now >= self.sanction_until.get(msg.sender, 0):
                self.stats['sanctions_applied'] += 1
                self.sanction_until[msg.sender] = now + SANCTION_TICKS
                log(f'VALIDATION_SANCTION worker={msg.sender} until={self.sanction_until[msg.sender]}')
            if now < self.sanction_until.get(msg.sender, 0):
                self.contradictions[msg.sender] = 0
            return False
        if any(a.worker == msg.sender and a.phase == 'accepted' and a.attempt not in running
               and a.started_at < msg.time < a.started_at + self.specs[a.task].duration
               # An earlier queued report can precede a restart or a state transition.
               for a in (self.attempts[i] for i in self.current.values())):
            self.stats['suspicious_reports'] += 1
            log(f'VALIDATION_SUSPICIOUS worker={msg.sender} task={msg.task_id} message={msg.id}')
        return True
