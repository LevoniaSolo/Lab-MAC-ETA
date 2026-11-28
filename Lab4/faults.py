"""Deterministic disturbances of the simulated transport and worker availability."""

from dataclasses import asdict, dataclass, replace

from agents import Worker, score
from models import Message, Task

FAULTS = ('worker_crash', 'message_loss', 'false_report', 'message_duplication')
DIAGNOSTIC_FAULTS = ('ack_loss',)
DUPLICATED_TYPES = ('TASK_RESULT', 'TASK_COMPLETE', 'TASK_OFFER')


@dataclass(frozen=True)
class FaultPlan:
    kind: str = 'none'
    worker: str = 'W3'
    task_id: int = 1
    crash_delay: int = 2
    duplicate_type: str = 'TASK_RESULT'

    @property
    def delivery_drop_limit(self) -> int:
        return 1


@dataclass(frozen=True)
class RepeatedLossPlan(FaultPlan):
    """A study-only variation on the same selective TASK_COMPLETE loss."""

    loss_limit: int = 2

    @property
    def delivery_drop_limit(self) -> int:
        return self.loss_limit


class FaultInjector:
    def __init__(self, plan: FaultPlan):
        if plan.kind not in ('none', *FAULTS, *DIAGNOSTIC_FAULTS) or plan.duplicate_type not in DUPLICATED_TYPES:
            raise ValueError('Unknown simulated fault or duplication target')
        if plan.crash_delay <= 0:
            raise ValueError('Crash delay must be positive')
        if isinstance(plan, RepeatedLossPlan) and (plan.kind != 'message_loss' or plan.loss_limit <= 0):
            raise ValueError('Repeated loss requires message_loss and a positive loss limit')
        self.plan = plan
        self.events: list[dict] = []
        self.offline: set[str] = set()
        self.lost_tasks: dict[int, int] = {}
        self.drop_count = 0
        self.duplicate_id: int | None = None

    def before_tick(self, now: int, workers: dict[str, Worker]) -> None:
        if self.plan.kind != 'worker_crash' or self.offline:
            return
        worker = workers[self.plan.worker]
        task = worker.running.get(self.plan.task_id)
        if task is None or now != task.started_at + self.plan.crash_delay or now >= task.started_at + task.duration:
            return
        self.offline.add(worker.id)
        self.lost_tasks.update({tid: now for tid in worker.running})
        self.events.append({
            'kind': 'worker_crash', 'tick': now, 'agent': worker.id, 'task_id': task.id,
            'before': {'online': True, 'resources': worker.snapshot(),
                       'computations': [asdict(running) for running in worker.running.values()]},
            'after': {'online': False, 'lost_tasks': sorted(worker.running)},
        })

    def outgoing(self, message: Message, worker: Worker | None, task: Task | None) -> Message:
        if (self.plan.kind != 'false_report' or message.sender != self.plan.worker
                or worker is None or task is None):
            return message
        initial_reject = (message.type == 'TASK_REJECT'
                          and message.payload.get('reason') == 'insufficient_resources')
        if message.type not in ('STATUS_RESPONSE', 'PROPOSAL') and not initial_reject:
            return message
        original = worker.snapshot()
        if original['cpu_used'] == 0 and original['ram_used'] == 0:
            return message
        idle = {**original, 'cpu_used': 0, 'ram_used': 0}
        if 'running_attempts' not in message.payload:
            idle.pop('running_attempts')
        correlation = {'round_id': message.payload['round_id']} if 'round_id' in message.payload else {}
        if message.type == 'STATUS_RESPONSE':
            changed = replace(message, payload={**idle, **correlation})
        else:
            if task.cpu > worker.cpu or task.ram > worker.ram:
                return message
            load, balance = score(worker.cpu, worker.ram, 0, 0, task)
            payload = {'load': load, 'balance': balance}
            if 'running_attempts' in message.payload:
                payload.update(idle)
            payload.update(correlation)
            changed = replace(message, type='PROPOSAL', payload=payload)
        self.events.append({
            'kind': 'false_report', 'tick': message.time, 'agent': message.sender,
            'task_id': message.task_id, 'message_id': message.id,
            'before': {'type': message.type, 'payload': message.payload, 'resources': original},
            'after': {'type': changed.type, 'payload': changed.payload},
        })
        return changed

    def delivery(self, now: int, message: Message) -> str:
        if message.receiver in self.offline:
            return 'worker_unavailable'
        target = {'message_loss': 'TASK_COMPLETE', 'ack_loss': 'TASK_COMPLETE_ACK'}.get(self.plan.kind)
        if (message.type == target and message.task_id == self.plan.task_id
                and self.drop_count < self.plan.delivery_drop_limit):
            self.drop_count += 1
            self.events.append({
                'kind': self.plan.kind, 'tick': now, 'agent': message.receiver,
                'task_id': message.task_id, 'message_id': message.id,
                'before': asdict(message), 'after': {'delivered': False},
            })
            return 'dropped'
        return 'duplicate' if message.id == self.duplicate_id else 'delivered'

    def after_delivery(self, now: int, message: Message) -> bool:
        if (self.plan.kind != 'message_duplication' or self.duplicate_id is not None
                or message.type != self.plan.duplicate_type or message.task_id != self.plan.task_id):
            return False
        self.duplicate_id = message.id
        self.events.append({
            'kind': 'message_duplication', 'tick': now, 'agent': message.receiver,
            'task_id': message.task_id, 'message_id': message.id,
            'before': {'message': asdict(message), 'delivery_tick': now},
            'after': {'message': asdict(message), 'scheduled_delivery_tick': now + 1},
        })
        return True
