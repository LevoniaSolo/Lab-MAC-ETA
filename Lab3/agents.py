from dataclasses import dataclass
from fractions import Fraction
from math import isfinite
from models import Task, TaskStatus, WorkerSpec

DEFAULT_AGING_ALPHA = 0.2
QUEUE_POLICIES = ('fifo', 'static', 'aging')


def score(cpu_total: int, ram_total: int, cpu_used: int, ram_used: int, task: Task) -> tuple[float, float]:
    cpu_left = cpu_total - cpu_used - task.cpu
    ram_left = ram_total - ram_used - task.ram
    if cpu_left < 0 or ram_left < 0:
        raise ValueError('Insufficient resources')
    load = ((cpu_used + task.cpu) / cpu_total + (ram_used + task.ram) / ram_total) / 2
    imbalance = abs(cpu_left / cpu_total - ram_left / ram_total)
    return load, imbalance


class Worker:
    def __init__(self, spec: WorkerSpec):
        self.id = spec.id
        self.cpu = spec.cpu
        self.ram = spec.ram
        self.running: dict[int, Task] = {}
        self.running_attempts: dict[int, int] = {}

    @property
    def cpu_used(self) -> int:
        return sum(t.cpu for t in self.running.values())

    @property
    def ram_used(self) -> int:
        return sum(t.ram for t in self.running.values())

    def can_accept(self, task: Task) -> bool:
        return self.cpu_used + task.cpu <= self.cpu and self.ram_used + task.ram <= self.ram

    def status(self) -> dict:
        return {'cpu': self.cpu, 'ram': self.ram, 'cpu_used': self.cpu_used, 'ram_used': self.ram_used}

    def snapshot(self) -> dict:
        return {**self.status(), 'running_attempts': tuple(self.running_attempts.values())}

    def proposal(self, task: Task) -> tuple[float, float] | None:
        if not self.can_accept(task):
            return None
        return score(self.cpu, self.ram, self.cpu_used, self.ram_used, task)

    def accept(self, task: Task, now: int, attempt: int | None = None) -> bool:
        if not self.can_accept(task):
            return False
        task.assigned_to = self.id
        task.status = TaskStatus.RUNNING
        task.started_at = now
        self.running[task.id] = task
        if attempt is not None:
            self.running_attempts[task.id] = attempt
        return True

    def complete(self, now: int) -> list[Task]:
        completed = [t for t in self.running.values() if t.started_at is not None and t.started_at + t.duration <= now]
        for task in completed:
            del self.running[task.id]
            self.running_attempts.pop(task.id, None)
            task.finished_at = now
            task.status = TaskStatus.COMPLETED
        return completed


class Client:
    id = 'G'

    def __init__(self):
        self.results: dict[int, dict] = {}

    def receive(self, task_id: int, result: dict) -> None:
        self.results[task_id] = result


class Coordinator:
    id = 'C'

    def __init__(self, mode: str, policy: str = 'static', aging_alpha: float = DEFAULT_AGING_ALPHA):
        if mode not in {'central', 'cnp'}:
            raise ValueError(f'Unknown mode: {mode}')
        if policy not in QUEUE_POLICIES:
            raise ValueError(f'Unknown queue policy: {policy}')
        if not isfinite(aging_alpha) or aging_alpha < 0:
            raise ValueError('aging_alpha must be finite and nonnegative')
        self.mode = mode
        self.policy = policy
        self.aging_alpha = Fraction(str(aging_alpha))
        self.pending: list[int] = []

    def effective_priority(self, task: Task, now: int) -> Fraction:
        return task.priority + self.aging_alpha * (now - task.arrival)

    def order(self, tasks: dict[int, Task], now: int = 0) -> list[int]:
        if self.policy == 'fifo':
            return sorted(self.pending, key=lambda tid: (tasks[tid].arrival, tid))
        if self.policy == 'aging':
            return sorted(self.pending, key=lambda tid: (
                -self.effective_priority(tasks[tid], now), tasks[tid].arrival, tid))
        return sorted(self.pending, key=lambda tid: (-tasks[tid].priority, tasks[tid].arrival, tid))
