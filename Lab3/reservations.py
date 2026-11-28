from dataclasses import dataclass, replace
from typing import Callable

from models import Message, Task


@dataclass
class ReservationStats:
    reservation_conflicting_candidates: int = 0
    reservation_deferred_rounds: int = 0
    reservation_alternatives: int = 0
    reservations_created: int = 0
    reservations_released: int = 0
    reservations_open: int = 0


@dataclass(frozen=True)
class Snapshot:
    message_id: int
    free_cpu: int
    free_ram: int
    running_attempts: frozenset[int]


@dataclass(frozen=True)
class Reservation:
    task_id: int
    worker: str
    cpu: int
    ram: int


class ReservationBook:
    def __init__(self):
        self.snapshots: dict[str, Snapshot] = {}
        self.pending: dict[int, Reservation] = {}
        self.stats = ReservationStats()

    def observe(self, message: Message) -> None:
        current = self.snapshots.get(message.sender)
        if current is not None and message.id <= current.message_id:
            return
        p = message.payload
        self.snapshots[message.sender] = Snapshot(
            message.id, p['cpu'] - p['cpu_used'], p['ram'] - p['ram_used'],
            frozenset(p['running_attempts']),
        )

    def select(self, task: Task, candidates: list[str], log: Callable[[str], None]) -> str | None:
        compatible = []
        for worker in candidates:
            snapshot = self.snapshots[worker]
            outstanding = [
                r for attempt, r in self.pending.items()
                if r.worker == worker and attempt not in snapshot.running_attempts
            ]
            reserved_cpu = sum(r.cpu for r in outstanding)
            reserved_ram = sum(r.ram for r in outstanding)
            if (task.cpu <= snapshot.free_cpu - reserved_cpu
                    and task.ram <= snapshot.free_ram - reserved_ram):
                compatible.append(worker)
                continue
            self.stats.reservation_conflicting_candidates += 1
            reason = 'newer_snapshot'
            if task.cpu <= snapshot.free_cpu and task.ram <= snapshot.free_ram:
                reason = 'pending_reservations'
            log(f'RESERVATION_EXCLUDED task={task.id} worker={worker} reason={reason} '
                f'required_cpu={task.cpu} required_ram={task.ram} snapshot={snapshot.message_id} '
                f'free_cpu={snapshot.free_cpu} free_ram={snapshot.free_ram} '
                f'reserved_cpu={reserved_cpu} reserved_ram={reserved_ram}')
        if not compatible:
            self.stats.reservation_deferred_rounds += 1
            return None
        winner = compatible[0]
        if winner != candidates[0]:
            self.stats.reservation_alternatives += 1
            log(f'RESERVATION_ALTERNATIVE task={task.id} worker={winner} instead_of={candidates[0]}')
        return winner

    def create(self, task: Task, worker: str, log: Callable[[str], None]) -> int:
        self.stats.reservations_created += 1
        attempt = self.stats.reservations_created
        self.pending[attempt] = Reservation(task.id, worker, task.cpu, task.ram)
        log(f'RESERVATION_CREATED attempt={attempt} task={task.id} worker={worker} '
            f'cpu={task.cpu} ram={task.ram} snapshot={self.snapshots[worker].message_id}')
        return attempt

    def release(self, attempt: int, accepted: bool, log: Callable[[str], None]) -> None:
        record = self.pending.pop(attempt)
        snapshot = self.snapshots[record.worker].message_id
        details = f'attempt={attempt} task={record.task_id} worker={record.worker} snapshot={snapshot}'
        reason = 'rejected'
        if accepted:
            log(f'RESERVATION_CONFIRMED {details}')
            reason = 'accounted_for_by_snapshot'
        self.stats.reservations_released += 1
        log(f'RESERVATION_RELEASED {details} reason={reason}')

    def metrics(self) -> ReservationStats:
        return replace(self.stats, reservations_open=len(self.pending))
