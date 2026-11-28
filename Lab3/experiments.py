import csv
import random
from pathlib import Path
from agents import DEFAULT_AGING_ALPHA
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


def write_rows(path: Path, rows: list[dict]) -> None:
    columns = list(dict.fromkeys(key for row in rows for key in row))
    with path.open('w', newline='', encoding='utf-8') as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def write_run(directory: Path, result: RunResult, scenario: str, policy: str,
              coordinator_capacity: int, max_negotiations: int,
              aging_alpha: float = DEFAULT_AGING_ALPHA, reservation: bool = False) -> dict:
    directory.mkdir(parents=True, exist_ok=True)
    metrics = {
        'scenario': scenario, 'policy': policy,
        'aging_alpha': aging_alpha, 'reservation': 'on' if reservation else 'off',
        'coordinator_capacity': coordinator_capacity, 'max_negotiations': max_negotiations,
        **result.metrics(),
    }
    prefix = f'{result.mode}_' if scenario == 'standard' else ''
    write_rows(directory / f'{prefix}metrics.csv', [metrics])
    write_rows(directory / f'{prefix}tasks.csv', [
        {
            'id': task.id, 'priority': task.priority, 'cpu': task.cpu, 'ram': task.ram,
            'duration': task.duration, 'arrival': task.arrival, 'deadline': task.deadline,
            'worker': task.assigned_to, 'status': task.status.value,
            'started_at': task.started_at, 'finished_at': task.finished_at,
            'wait': task.started_at - task.arrival if task.started_at is not None else None,
            'deadline_met': task.finished_at is not None and task.finished_at <= task.deadline,
            'starts': result.starts[task.id], 'completions': result.completions[task.id],
            'deliveries': result.deliveries[task.id],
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
    return metrics


def compare(count: int = 20, seeds: tuple[int, ...] = (11, 22, 33),
            output: str = 'results', coordinator_capacity: int = 5,
            max_negotiations: int = 4, policy: str = 'static',
            aging_alpha: float = DEFAULT_AGING_ALPHA, reservation: bool = False) -> list[dict]:
    directory = Path(output)
    directory.mkdir(parents=True, exist_ok=True)
    rows = []
    for scenario, interval in [('low', 9), ('medium', 4), ('high', 1)]:
        for seed in seeds:
            specs = workload(count, seed, interval)
            for mode in ('central', 'cnp'):
                result = Simulation(specs, mode, coordinator_capacity=coordinator_capacity,
                                    max_negotiations=max_negotiations, policy=policy,
                                    aging_alpha=aging_alpha, reservation=reservation).run()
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
            avg = lambda key: sum(r[key] for r in group) / len(group)
            print(f"{scenario:<9} {mode:<9} {avg('makespan'):>8.1f} {avg('avg_wait'):>8.1f} {avg('messages_total'):>8.1f} {avg('messages_coordination'):>11.1f} {100*avg('cpu_utilization'):>7.1f}%")
