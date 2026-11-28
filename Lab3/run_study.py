"""Run and validate the final deterministic Lab 3 experiments."""

import argparse
import csv
import json
import platform
from collections import Counter
from dataclasses import asdict, dataclass, replace
from hashlib import sha256
from itertools import product
from math import fsum
from pathlib import Path

from agents import DEFAULT_AGING_ALPHA, QUEUE_POLICIES
from experiments import write_rows, write_run
from models import DEFAULT_WORKERS
from scenarios import SCENARIOS, conflict_workload
from simulation import Simulation


LAB = Path(__file__).resolve().parent
ALPHAS = (0.0, 0.05, 0.1, 0.2, 0.5)
PROTOCOLS = ('central', 'cnp')
CONTROLS = ((5, 4), (100, 4), (100, 1))
CONFIG_FIELDS = ('scenario', 'protocol', 'policy', 'alpha', 'reservation', 'K', 'P')
DELTA_METRICS = ('makespan', 'avg_wait', 'max_wait', 'avg_wait_p1', 'avg_wait_p3',
                 'deadline_met_share', 'messages_total', 'retry_rounds',
                 'offer_resource_rejections', 'jain_index')


@dataclass(frozen=True)
class Config:
    scenario: str
    protocol: str
    policy: str
    reservation: bool
    K: int = 5
    P: int = 4
    alpha: float = DEFAULT_AGING_ALPHA

    def fields(self) -> dict:
        return {'scenario': self.scenario, 'protocol': self.protocol, 'policy': self.policy,
                'alpha': self.alpha if self.policy == 'aging' else 'n/a',
                'reservation': 'on' if self.reservation else 'off', 'K': self.K, 'P': self.P}

    def path(self) -> Path:
        policy = f'aging-{self.alpha:g}' if self.policy == 'aging' else self.policy
        return (Path(self.scenario) / self.protocol / policy
                / f'reservation-{"on" if self.reservation else "off"}' / f'k{self.K}-p{self.P}')


def plan() -> dict[str, list[Config]]:
    a = [Config(*args) for args in product(SCENARIOS, PROTOCOLS, QUEUE_POLICIES, (False, True))]
    b = [Config(s, 'central', 'aging', r, alpha=alpha)
         for s, alpha, r in product(('mixed', 'starvation'), ALPHAS, (False, True))]
    c = [Config('contention', p, 'static', r, *kp)
         for p, kp, r in product(PROTOCOLS, CONTROLS, (False, True))]
    return {'A': a, 'B': b, 'C': c}


def jain_index(samples) -> float | None:
    speeds = [duration / (wait + duration) for duration, wait in samples]
    if not speeds:
        return None
    return fsum(speeds) ** 2 / (len(speeds) * fsum(speed ** 2 for speed in speeds))


def percent_change(value: float | None, baseline: float | None) -> float | None:
    if value is None or baseline is None or baseline == 0:
        return None
    return round(100 * (value - baseline) / baseline, 6)


def verify_run(specs, result, metrics: dict) -> None:
    once = {spec.id: 1 for spec in specs}
    workers = {worker.id: worker for worker in DEFAULT_WORKERS}
    cpu_changes = {worker: Counter() for worker in workers}
    ram_changes = {worker: Counter() for worker in workers}
    if [task.id for task in result.tasks] != list(once):
        raise ValueError('Output task IDs differ from input IDs')
    if any(counts != once for counts in (result.starts, result.completions, result.deliveries)):
        raise ValueError('A task did not start, finish, or reach the client exactly once')
    if any(metrics[key] != 0 for key in
           ('missing_tasks', 'duplicate_tasks', 'resource_violations', 'reservations_open')):
        raise ValueError('A run invariant failed')
    if metrics['reservations_created'] != metrics['reservations_released']:
        raise ValueError('Reservation totals are unbalanced')
    for spec, task in zip(specs, result.tasks):
        if any(getattr(task, key) != value for key, value in asdict(spec).items()):
            raise ValueError(f'Input fields changed for task {task.id}')
        if (task.status.value != 'COMPLETED' or task.assigned_to not in workers
                or task.started_at < task.arrival or task.finished_at != task.started_at + task.duration):
            raise ValueError(f'Invalid execution for task {task.id}')
        cpu_changes[task.assigned_to][task.started_at] += task.cpu
        cpu_changes[task.assigned_to][task.finished_at] -= task.cpu
        ram_changes[task.assigned_to][task.started_at] += task.ram
        ram_changes[task.assigned_to][task.finished_at] -= task.ram
    for worker in workers.values():
        cpu = ram = 0
        for tick in sorted(cpu_changes[worker.id]):
            cpu += cpu_changes[worker.id][tick]
            ram += ram_changes[worker.id][tick]
            if not (0 <= cpu <= worker.cpu and 0 <= ram <= worker.ram):
                raise ValueError(f'Resource limit exceeded for {worker.id} at tick {tick}')
        if cpu or ram:
            raise ValueError(f'Resources remain allocated on {worker.id}')


def run_one(config: Config, specs, directory: Path) -> dict:
    result = Simulation(specs, config.protocol, coordinator_capacity=config.K,
                        max_negotiations=config.P, policy=config.policy,
                        aging_alpha=config.alpha, reservation=config.reservation).run()
    verify_run(specs, result, result.metrics())
    metrics = write_run(directory, result, config.scenario, config.policy, config.K, config.P,
                        aging_alpha=config.alpha, reservation=config.reservation)
    fairness = jain_index((t.duration, t.started_at - t.arrival) for t in result.tasks)
    low, high = metrics['avg_wait_p1'], metrics['avg_wait_p3']
    return {**config.fields(), **metrics, 'jain_index': round(fairness, 6),
            'avg_wait_gap_p1_p3': round(low - high, 3) if low is not None and high is not None else None}


def compare_artifacts(first: Path, second: Path, protocol: str, *, same_policy: bool = True) -> None:
    names = ['tasks.csv', f'{protocol}_messages.csv']
    if same_policy:
        names += ['metrics.csv', f'{protocol}_events.txt']
    for name in names:
        if (first / name).read_bytes() != (second / name).read_bytes():
            raise ValueError(f'{name} differs between {first} and {second}')


def file_metrics(directory: Path) -> dict:
    with (directory / 'metrics.csv').open(newline='', encoding='utf-8') as handle:
        row, = csv.DictReader(handle)
    return row


def add_deltas(series: str, config: Config, row: dict, indexed: dict) -> dict:
    baselines = {'vs_reservation_off': replace(config, reservation=False)}
    if series == 'A':
        baselines['vs_static'] = replace(config, policy='static', alpha=DEFAULT_AGING_ALPHA)
        baselines['vs_central'] = replace(config, protocol='central')
    if series == 'B':
        baselines['vs_alpha_0'] = replace(config, alpha=0.0)
    changes = {
        f'{metric}_pct_{label}': percent_change(row[metric], indexed[baseline][metric])
        for label, baseline in baselines.items() for metric in DELTA_METRICS
    }
    return {**row, **changes}


def run_study(output: Path) -> None:
    if output.exists() and any(output.iterdir()):
        raise ValueError(f'Use a new or empty output directory: {output}')
    output.mkdir(parents=True, exist_ok=True)
    inputs = {scenario: tuple(conflict_workload(scenario)) for scenario in SCENARIOS}
    configurations = plan()
    seen, indexed = {}, {}
    report = {'series': {}, 'cross_series_duplicates': 0, 'alpha_zero_matches': 0,
              'stage2_control_matches': 0, 'repeat_matches': 0}
    for series, expected_count in zip(configurations, (36, 20, 12)):
        configs = configurations[series]
        if len(configs) != expected_count or len(set(configs)) != expected_count:
            raise ValueError(f'Wrong configuration count in series {series}')
        for config in configs:
            directory = output / 'runs' / series / config.path()
            row = run_one(config, inputs[config.scenario], directory)
            if config in seen:
                compare_artifacts(seen[config], directory, config.protocol)
                if indexed[config] != row:
                    raise ValueError(f'Derived metrics differ across series for {config}')
                report['cross_series_duplicates'] += 1
            else:
                seen[config], indexed[config] = directory, row
            if series == 'B' and config.alpha == 0:
                static = replace(config, policy='static', alpha=DEFAULT_AGING_ALPHA)
                compare_artifacts(seen[static], directory, config.protocol, same_policy=False)
                static_metrics, aging_metrics = file_metrics(seen[static]), file_metrics(directory)
                for field in ('policy', 'aging_alpha'):
                    del static_metrics[field], aging_metrics[field]
                if static_metrics != aging_metrics:
                    raise ValueError(f'Alpha zero differs from static for {config}')
                report['alpha_zero_matches'] += 1
            if series == 'C':
                reference = (LAB / 'results/stage2/B' / f'k{config.K}-p{config.P}'
                             / config.fields()['reservation'] / config.protocol)
                compare_artifacts(reference, directory, config.protocol)
                report['stage2_control_matches'] += 1
        report['series'][series] = len(configs)

    repeats = (Config('mixed', 'cnp', 'aging', True), Config('starvation', 'central', 'aging', False),
               Config('contention', 'cnp', 'static', True, 100, 4))
    for config in repeats:
        directory = output / 'verification_repeats' / config.path()
        repeated = run_one(config, inputs[config.scenario], directory)
        compare_artifacts(seen[config], directory, config.protocol)
        if indexed[config] != repeated:
            raise ValueError(f'Derived metrics differ on repeat for {config}')
        report['repeat_matches'] += 1

    tables = output / 'tables'
    tables.mkdir()
    common = (*CONFIG_FIELDS, 'makespan', 'avg_wait', 'deadline_met_share', 'jain_index')
    priority_fields = tuple(f'{metric}_p{p}' for p in (1, 2, 3)
                            for metric in ('avg_wait', 'max_wait', 'deadline_met_share'))
    costs = ('messages_total', 'retry_rounds', 'offer_resource_rejections',
             'reservation_conflicting_candidates', 'reservation_deferred_rounds', 'reservation_alternatives')
    for series, configs in configurations.items():
        rows = [add_deltas(series, config, indexed[config], indexed) for config in configs]
        write_rows(output / f'series_{series}.csv', rows)
        selected = (*common, *costs) if series == 'C' else (*common, *priority_fields, 'avg_wait_gap_p1_p3', *costs)
        write_rows(tables / f'table_{series}.csv', [{key: row[key] for key in selected} for row in rows])
    parameters = {
        'python': platform.python_version(),
        'workers': [asdict(worker) for worker in DEFAULT_WORKERS],
        'inputs': {name: [asdict(spec) for spec in specs] for name, specs in inputs.items()},
        'series': {name: [config.fields() for config in configs] for name, configs in configurations.items()},
        'source_sha256': {name: sha256((LAB / name).read_bytes()).hexdigest() for name in
                          ('agents.py', 'experiments.py', 'models.py', 'reservations.py',
                           'scenarios.py', 'simulation.py', 'run_study.py')},
    }
    for name, data in (('parameters', parameters), ('verification', report)):
        (output / f'{name}.json').write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n',
                                             encoding='utf-8')
    print(json.dumps(report, ensure_ascii=False, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=LAB / 'results/final')
    args = parser.parse_args()
    run_study(args.output)


if __name__ == '__main__':
    main()
