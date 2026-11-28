"""Run and verify the paired Lab 4 stage 0 experiments."""

import argparse
import csv
import json
import re
from collections import Counter, defaultdict
from dataclasses import asdict
from itertools import product
from pathlib import Path

from experiments import write_rows, write_run
from faults import FAULTS, FaultPlan
from models import DEFAULT_WORKERS
from reliability_scenarios import BASELINE_ALPHA, BASELINE_HORIZON, reliability_workload
from simulation import Simulation


LAB = Path(__file__).resolve().parent
MODES = ('central', 'cnp')
CAPACITY = 5
PARALLEL = 4
LIFECYCLE = re.compile(r't=(\d+) TASK (\d+) (START|COMPLETE) on (\w+)(?: \(CPU=\d+, RAM=\d+\))?')
IGNORED_RESULT = re.compile(r't=(\d+) PROTECTION_IGNORED reason=duplicate type=TASK_RESULT .* message=(\d+)')


def read_csv(path: Path) -> list[dict]:
    with path.open(newline='', encoding='utf-8') as handle:
        return list(csv.DictReader(handle))


def verify_trace(directory: Path, mode: str) -> None:
    """Recompute counts from serialized events, transport and fault traces."""
    metrics, = read_csv(directory / 'metrics.csv')
    tasks = {int(r['id']): r for r in read_csv(directory / 'tasks.csv')}
    sent = {r['id']: r for r in read_csv(directory / f'{mode}_messages.csv')}
    transport = read_csv(directory / 'transport.csv')
    faults = [json.loads(line) for line in (directory / 'faults.jsonl').read_text(encoding='utf-8').splitlines()]
    state = json.loads((directory / 'run_state.json').read_text(encoding='utf-8'))
    arrival_ids = {int(r['task_id']) for r in sent.values() if r['type'] == 'NEW_TASK'}
    starts, completions, results = defaultdict(list), defaultdict(list), defaultdict(list)
    workers = {worker.id: worker for worker in DEFAULT_WORKERS}
    active = {worker: set() for worker in workers}
    lost = {}
    for row in faults:
        if row['kind'] == 'worker_crash':
            lost.update({tid: row['tick'] for tid in row['after']['lost_tasks']})
    events = (directory / f'{mode}_events.txt').read_text(encoding='utf-8').splitlines()
    ignored_results = {(int(match[1]), match[2]) for line in events
                       if (match := IGNORED_RESULT.fullmatch(line))}
    for line in events:
        match = LIFECYCLE.fullmatch(line)
        if not match:
            continue
        tick, tid, phase, worker = match.groups()
        tick, tid = int(tick), int(tid)
        if phase == 'START':
            starts[tid].append(tick)
            active[worker].add(tid)
        else:
            completions[tid].append(tick)
            active[worker].remove(tid)
        if any(sum(int(tasks[t][resource]) for t in active[worker]) > getattr(workers[worker], resource)
               for resource in ('cpu', 'ram')):
            raise ValueError(f'Observed resource excess on {worker} in {directory}')
    delivered_ids = {}
    result_deliveries = 0
    for row in transport:
        original = sent[row['message_id']]
        for key in ('sender', 'receiver', 'type', 'task_id'):
            if row[key] != original[key]:
                raise ValueError(f'Transport changed message {row["message_id"]}')
        tick = int(row['tick'])
        if row['delivery'] == 'delivered':
            delivered_ids[row['message_id']] = tick
        elif row['delivery'] == 'duplicate' and delivered_ids.get(row['message_id']) != tick - 1:
            raise ValueError(f'Duplicate without matching original in {directory}')
        if row['type'] == 'TASK_RESULT' and row['delivery'] in ('delivered', 'duplicate'):
            result_deliveries += 1
            if (tick, row['message_id']) not in ignored_results:
                results[int(row['task_id'])].append(tick)
    for tid, row in tasks.items():
        for key, ticks in (('worker_start_ticks', starts.get(tid, [])),
                           ('worker_completion_ticks', completions.get(tid, [])),
                           ('client_delivery_ticks', results.get(tid, []))):
            if json.loads(row[key]) != ticks:
                raise ValueError(f'Timeline mismatch for task {tid}, {key}')
    counts = Counter(row['delivery'] for row in transport)
    expected = {
        'arrived': len(arrival_ids), 'unique_started': len(starts), 'completed': len(completions),
        'unique_delivered': len(results), 'lost_on_crash': len(lost),
        'unfinished_computations': len(arrival_ids - completions.keys()),
        'completed_undelivered': len(completions.keys() - results.keys()),
        'without_client_result': len(arrival_ids - results.keys()),
        'repeat_starts': sum(len(values) - 1 for values in starts.values()),
        'repeat_completions': sum(len(values) - 1 for values in completions.values()),
        'repeat_result_processing': sum(len(values) - 1 for values in results.values()),
        'fault_events': len(faults), 'lost_messages': counts['dropped'],
        'duplicate_deliveries': counts['duplicate'],
        'unhandled_on_offline_worker': counts['worker_unavailable'],
        'rounds_open': len(state['rounds']), 'reservations_open': len(state['reservations']),
        'messages_total': len(sent), 'resource_violations': 0,
    }
    for key, value in expected.items():
        if int(metrics[key]) != value:
            raise ValueError(f'{directory}: {key} disagrees with trace ({value})')
    if 'protection' in state:
        guard = state['protection']
        executions = guard['executions']
        grouped_starts = defaultdict(list)
        for execution in executions:
            grouped_starts[execution['task']].extend(execution['starts'])
        if {tid: sorted(ticks) for tid, ticks in grouped_starts.items()} != dict(starts):
            raise ValueError(f'Attempt start history differs from worker trace in {directory}')
        additional = {
            'result_message_deliveries': result_deliveries, 'logical_results': len(results),
            'physical_attempt_starts': sum(map(len, starts.values())),
            'physical_attempt_completions': sum(map(len, completions.values())),
            'erroneous_repeat_starts': sum(len(e['starts']) - 1 for e in executions),
            'open_assignments': len(guard['current']), 'open_delivery_obligations': len(guard['delivery_pending']),
            'delivery_acks_sent': sum(r['type'] == 'TASK_COMPLETE_ACK' for r in sent.values()),
        }
        for key, value in additional.items():
            if int(metrics[key]) != value:
                raise ValueError(f'{directory}: {key} disagrees with trace ({value})')
    if state['fault_plan']['kind'] == 'none' and faults:
        raise ValueError(f'Unexpected fault in {directory}')
    if state['fault_plan']['kind'] != 'none' and not faults:
        raise ValueError(f'Planned fault did not trigger in {directory}')
    last_result = max((tick for ticks in results.values() for tick in ticks), default=None)
    if metrics['last_result_at'] != ('' if last_result is None else str(last_result)):
        raise ValueError(f'Last delivery differs in {directory}')
    if metrics['stop_reason'] == 'observation_limit':
        if metrics['makespan'] or int(metrics['stop_tick']) != int(metrics['horizon']) - 1:
            raise ValueError(f'Invalid horizon stop in {directory}')
    elif metrics['stop_reason'] == 'terminal_task_failure':
        if metrics['makespan'] or arrival_ids != results.keys() | {int(t) for t in state['protection']['failed']}:
            raise ValueError(f'Invalid terminal failure in {directory}')
    elif (arrival_ids != results.keys() or metrics['makespan'] != str(last_result)
          or state['reservations'] or state['rounds']):
        raise ValueError(f'Run incorrectly marked complete in {directory}')
    elif 'protection' in state and (guard['current'] or guard['delivery_pending']):
        raise ValueError(f'Completed run retains a delivery obligation or assignment in {directory}')


def run_case(output: Path, scenario: str, mode: str, fault: FaultPlan, *,
             reservation: bool = True, protections=()) -> dict:
    specs = reliability_workload(scenario)
    result = Simulation(specs, mode, policy='aging', aging_alpha=BASELINE_ALPHA,
                        coordinator_capacity=CAPACITY, max_negotiations=PARALLEL,
                        reservation=reservation, fault_plan=fault, protections=protections).run(BASELINE_HORIZON)
    metrics = write_run(output, result, scenario, 'aging', CAPACITY, PARALLEL,
                        BASELINE_ALPHA, reservation, fault, BASELINE_HORIZON)
    verify_trace(output, mode)
    return metrics


def run_baseline(directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    rows, diagnostics = [], []
    for scenario, mode in product(FAULTS, MODES):
        input_fields = ('id', 'arrival', 'cpu', 'ram', 'duration', 'priority', 'deadline')
        pair = []
        for fault in (FaultPlan(), FaultPlan(scenario)):
            output = directory / 'runs' / scenario / mode / fault.kind
            rows.append(run_case(output, scenario, mode, fault))
            pair.append([tuple(row[key] for key in input_fields) for row in read_csv(output / 'tasks.csv')])
        if pair[0] != pair[1]:
            raise ValueError(f'Input tasks differ between the paired runs for {scenario}/{mode}')
    for mode in MODES:
        variants = (
            ('duplicate_complete', 'message_duplication',
             FaultPlan('message_duplication', duplicate_type='TASK_COMPLETE'), True),
            ('duplicate_offer', 'message_duplication',
             FaultPlan('message_duplication', duplicate_type='TASK_OFFER'), True),
            ('duplicate_last_result', 'message_duplication',
             FaultPlan('message_duplication', task_id=2), True),
            ('false_report_reservation_off', 'false_report', FaultPlan('false_report'), False),
            ('none_reservation_off', 'false_report', FaultPlan(), False),
        )
        for label, scenario, fault, reservation in variants:
            output = directory / 'diagnostics' / label / mode
            diagnostics.append({'variant': label, **run_case(output, scenario, mode, fault,
                                                            reservation=reservation)})
    write_rows(directory / 'summary.csv', rows)
    write_rows(directory / 'diagnostics.csv', diagnostics)
    parameters = {
        'capacity': CAPACITY, 'parallel': PARALLEL, 'policy': 'aging', 'alpha': BASELINE_ALPHA,
        'reservation': True, 'horizon': BASELINE_HORIZON,
        'workers': [asdict(worker) for worker in DEFAULT_WORKERS],
        'inputs': {scenario: [asdict(task) for task in reliability_workload(scenario)] for scenario in FAULTS},
        'fault_plans': {scenario: asdict(FaultPlan(scenario)) for scenario in FAULTS},
    }
    (directory / 'parameters.json').write_text(json.dumps(parameters, indent=2) + '\n', encoding='utf-8')
    print(f'Verified {len(rows)} paired runs and {len(diagnostics)} diagnostics: {directory}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=LAB / 'results/baseline')
    run_baseline(parser.parse_args().output)


if __name__ == '__main__':
    main()
