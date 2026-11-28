import csv
from dataclasses import asdict
import json
import random
from pathlib import Path
from agents import DEFAULT_AGING_ALPHA
from faults import FaultPlan
from models import TaskSpec
from simulation import RunResult, Simulation


def workload(count: int, seed: int, interval: int) -> list[TaskSpec]:
    rng = random.Random(seed)
    result = []
    for i in range(count):
        arrival = i * interval
        duration = rng.randint(3, 9)
        result.append(TaskSpec(
            id=i + 1,
            cpu=rng.randint(1, 4),
            ram=rng.choice((2, 4, 6, 8)),
            duration=duration,
            priority=rng.randint(1, 3),
            deadline=arrival + duration + 18,
            arrival=arrival,
        ))
    return result


def write_rows(path: Path, rows: list[dict], columns=None) -> None:
    if columns is None:
        columns = list(dict.fromkeys(key for row in rows for key in row))
    with path.open('w', newline='', encoding='utf-8') as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def task_observation(result: RunResult, task) -> dict:
    obs = result.observation
    tid = task.id
    if tid in obs.lost_tasks:
        physical = 'lost_on_crash'
    elif task.arrival > result.finish_time:
        physical = 'not_arrived'
    else:
        physical = task.status.value.lower()
    if tid in obs.coordinator_completions:
        coordinator = 'completion_processed'
    elif tid in obs.coordinator_accepts:
        coordinator = 'assignment_accepted'
    elif tid in obs.rounds:
        coordinator = obs.rounds[tid]['phase']
    elif tid in obs.coordinator_arrivals:
        coordinator = 'waiting'
    else:
        coordinator = 'not_processed'
    return {
        'physical_state': physical,
        'coordinator_state': coordinator,
        'coordinator_arrival_at': obs.coordinator_arrivals.get(tid),
        'coordinator_accept_at': obs.coordinator_accepts.get(tid),
        'coordinator_completion_ticks': json.dumps(obs.coordinator_completions.get(tid, [])),
        'worker_start_ticks': json.dumps(obs.start_ticks.get(tid, [])),
        'worker_completion_ticks': json.dumps(obs.completion_ticks.get(tid, [])),
        'client_delivery_ticks': json.dumps(obs.result_ticks.get(tid, [])),
        'lost_at': obs.lost_tasks.get(tid),
    }


def write_run(directory: Path, result: RunResult, scenario: str, policy: str,
              coordinator_capacity: int, max_negotiations: int,
              aging_alpha: float = DEFAULT_AGING_ALPHA, reservation: bool = False,
              fault_plan: FaultPlan = FaultPlan(), horizon: int = 10000) -> dict:
    directory.mkdir(parents=True, exist_ok=True)
    metrics = {
        'scenario': scenario, 'policy': policy,
        'aging_alpha': aging_alpha, 'reservation': 'on' if reservation else 'off',
        'coordinator_capacity': coordinator_capacity, 'max_negotiations': max_negotiations,
        'fault': fault_plan.kind, 'horizon': horizon,
        'duplication_target': fault_plan.duplicate_type if fault_plan.kind == 'message_duplication' else None,
        'target_task': fault_plan.task_id if fault_plan.kind in
        ('worker_crash', 'message_loss', 'message_duplication', 'ack_loss') else None,
        **result.metrics(),
    }
    if result.observation.protection:
        metrics['protections'] = '+'.join(result.observation.protection['enabled'])
    prefix = f'{result.mode}_' if scenario == 'standard' else ''
    write_rows(directory / f'{prefix}metrics.csv', [metrics])
    write_rows(directory / f'{prefix}tasks.csv', [
        {
            'id': task.id, 'priority': task.priority, 'cpu': task.cpu, 'ram': task.ram,
            'duration': task.duration, 'arrival': task.arrival, 'deadline': task.deadline,
            'worker': task.assigned_to, 'status': task.status.value,
            'started_at': task.started_at, 'finished_at': task.finished_at,
            'wait': (result.observation.start_ticks[task.id][0] - task.arrival
                     if task.id in result.observation.start_ticks else None),
            'deadline_met': task.finished_at is not None and task.finished_at <= task.deadline,
            'starts': result.starts[task.id], 'completions': result.completions[task.id],
            'deliveries': result.deliveries[task.id],
            **task_observation(result, task),
        }
        for task in result.tasks
    ])
    write_rows(directory / f'{result.mode}_messages.csv', [
        {
            'id': m.id, 'time': m.time, 'sender': m.sender, 'receiver': m.receiver,
            'type': m.type, 'task_id': m.task_id, 'payload': repr(m.payload),
        }
        for m in result.messages
    ])
    (directory / f'{result.mode}_events.txt').write_text('\n'.join(result.events) + '\n', encoding='utf-8')
    obs = result.observation
    write_rows(directory / 'transport.csv', obs.transport,
               ('tick', 'message_id', 'type', 'task_id', 'sender', 'receiver', 'delivery'))
    (directory / 'faults.jsonl').write_text(
        ''.join(json.dumps(row, ensure_ascii=False) + '\n' for row in obs.fault_events), encoding='utf-8')
    state = asdict(obs)
    del state['transport'], state['fault_events']
    if not state['protection']:
        del state['protection']
    state.update(fault_plan=asdict(fault_plan), horizon=horizon, stop_tick=result.finish_time,
                 tasks_without_result=[t.id for t in result.tasks if t.arrival <= result.finish_time
                                       and not result.deliveries[t.id]],
                 unfinished_computations=[t.id for t in result.tasks if t.arrival <= result.finish_time
                                          and not result.completions[t.id]])
    (directory / 'run_state.json').write_text(json.dumps(state, ensure_ascii=False, indent=2) + '\n',
                                             encoding='utf-8')
    return metrics


def compare(count: int = 20, seeds: tuple[int, ...] = (11, 22, 33),
            output: str = 'results', coordinator_capacity: int = 5,
            max_negotiations: int = 4, policy: str = 'static',
            aging_alpha: float = DEFAULT_AGING_ALPHA, reservation: bool = False,
            horizon: int = 10000, protections=()) -> list[dict]:
    directory = Path(output)
    directory.mkdir(parents=True, exist_ok=True)
    rows = []
    for scenario, interval in [('low', 9), ('medium', 4), ('high', 1)]:
        for seed in seeds:
            specs = workload(count, seed, interval)
            for mode in ('central', 'cnp'):
                result = Simulation(specs, mode, coordinator_capacity=coordinator_capacity,
                                    max_negotiations=max_negotiations, policy=policy,
                                    aging_alpha=aging_alpha, reservation=reservation,
                                    protections=protections).run(horizon)
                row = {'scenario': scenario, 'seed': seed, 'policy': policy,
                       'aging_alpha': aging_alpha, 'reservation': 'on' if reservation else 'off',
                       'coordinator_capacity': coordinator_capacity,
                       'max_negotiations': max_negotiations, **result.metrics()}
                rows.append(row)
    write_rows(directory / 'metrics.csv', rows)
    return rows


def summary(rows: list[dict]) -> None:
    print(f"{'LOAD':<9} {'MODE':<9} {'FINISH':>8} {'WAIT':>8} {'MSG':>8} {'COORD MSG':>11} {'CPU%':>8}")
    for scenario in ('low', 'medium', 'high'):
        for mode in ('central', 'cnp'):
            group = [r for r in rows if r['scenario'] == scenario and r['mode'] == mode]
            def average(key, scale=1):
                values = [row[key] for row in group if row[key] is not None]
                return f'{scale * sum(values) / len(values):.1f}' if values else 'n/a'

            print(f"{scenario:<9} {mode:<9} {average('makespan'):>8} {average('avg_wait'):>8} "
                  f"{average('messages_total'):>8} {average('messages_coordination'):>11} "
                  f"{average('cpu_utilization', 100):>7}%")
