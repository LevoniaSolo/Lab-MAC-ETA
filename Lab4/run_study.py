"""Run and audit the final Lab 4 reliability study."""

import argparse
from ast import literal_eval
from collections import Counter
from dataclasses import asdict, dataclass, replace
from hashlib import sha256
from itertools import product
import json
from pathlib import Path

from experiments import write_rows, write_run
from faults import FAULTS, FaultPlan, RepeatedLossPlan
from models import DEFAULT_WORKERS, TaskSpec
from protections import MAX_RETRANSMISSIONS, MAX_ROUNDS, PROTECTIONS, SANCTION_THRESHOLD, SANCTION_TICKS
from reliability_scenarios import BASELINE_ALPHA, BASELINE_HORIZON, reliability_workload
from run_baseline import CAPACITY, LAB, MODES, PARALLEL, read_csv, verify_trace
from simulation import Simulation


@dataclass(frozen=True)
class Case:
    series: str
    variant: str
    scenario: str
    mode: str
    fault: FaultPlan
    defenses: tuple[str, ...] = ()
    capacity: int = CAPACITY
    horizon: int = BASELINE_HORIZON

    def path(self) -> Path:
        return Path(self.series) / self.variant / self.scenario / self.mode


UNRECOVERABLE = 'unrecoverable_w3'
B_VARIANTS = (
    ('recovery_only', 'worker_crash', FaultPlan('worker_crash'), ('recovery',)),
    ('reliable_only', 'message_loss', FaultPlan('message_loss'), ('reliable_delivery',)),
    ('validation_only', 'false_report', FaultPlan('false_report'), ('validation',)),
    ('duplicate_result', 'message_duplication', FaultPlan('message_duplication'), ('idempotency',)),
    ('duplicate_offer', 'message_duplication', FaultPlan('message_duplication', duplicate_type='TASK_OFFER'),
     ('idempotency',)),
    ('duplicate_complete', 'message_duplication', FaultPlan('message_duplication', duplicate_type='TASK_COMPLETE'),
     ('idempotency',)),
)


def study_plan() -> list[Case]:
    cases = [
        Case('A', label, scenario, mode, FaultPlan(scenario if faulty else 'none'), defenses)
        for scenario, mode in product(FAULTS, MODES)
        for label, faulty, defenses in (('A', False, ()), ('B', True, ()),
                                        ('C', True, PROTECTIONS), ('D', False, PROTECTIONS))
    ]
    cases += [Case('B', label, scenario, mode, fault, defenses)
              for mode in MODES for label, scenario, fault, defenses in B_VARIANTS]
    for mode in MODES:
        cases.extend(
            Case('C', f'c1_{fault}', 'worker_crash', mode, FaultPlan(fault), PROTECTIONS, 2, 240)
            for fault in ('none', 'worker_crash')
        )
        cases.extend(
            Case('C', f'c2_loss_{losses}', 'message_loss', mode, RepeatedLossPlan('message_loss', loss_limit=losses),
                 ('reliable_delivery',))
            for losses in (1, 2, 3)
        )
        cases.extend(
            Case('C', f'c3_{label}', UNRECOVERABLE, mode, FaultPlan(fault), defenses, CAPACITY, 240)
            for label, fault, defenses in (('control', 'none', PROTECTIONS),
                                            ('unprotected', 'worker_crash', ()),
                                            ('protected', 'worker_crash', PROTECTIONS))
        )
        cases.extend(
            Case('C', f'c4_ack_task_{tid}', 'message_loss', mode, FaultPlan('ack_loss', task_id=tid), PROTECTIONS)
            for tid in (1, 3)
        )
    return cases


def input_tasks(scenario: str) -> list[TaskSpec]:
    if scenario != UNRECOVERABLE:
        return reliability_workload(scenario)
    return [
        TaskSpec(1, 9, 12, 24, 2, 54, 0),
        TaskSpec(2, 7, 10, 8, 3, 50, 12),
        TaskSpec(3, 4, 8, 8, 1, 52, 14),
    ]


def rate(count: int, total: int) -> float | None:
    return round(count / total, 6) if total else None


def simulate(case: Case):
    return Simulation(input_tasks(case.scenario), case.mode, policy='aging', aging_alpha=BASELINE_ALPHA,
                      coordinator_capacity=case.capacity, max_negotiations=PARALLEL, reservation=True,
                      fault_plan=case.fault, protections=case.defenses).run(case.horizon)


def archive_reference(case: Case) -> Path | None:
    archive = LAB / 'results/stage1'
    if case.series == 'A':
        return archive / 'runs' / case.scenario / case.mode / case.variant
    if case.series == 'B' and case.variant != 'duplicate_result':
        return archive / 'diagnostics' / case.variant / case.mode
    return None


def audit_fault(case: Case, events, sent, transport) -> None:
    kind = case.fault.kind
    if kind == 'none':
        if events:
            raise ValueError('Fault in clean control')
        return
    if not events or any(event['kind'] != kind for event in events):
        raise ValueError(f'Incorrect injection for {case}')
    by_id = {int(r['id']): r for r in sent}
    dropped = [r for r in transport if r['delivery'] == 'dropped']
    if kind in ('message_loss', 'ack_loss'):
        expected_type = 'TASK_COMPLETE' if kind == 'message_loss' else 'TASK_COMPLETE_ACK'
        if len(dropped) != case.fault.delivery_drop_limit or len(events) != len(dropped):
            raise ValueError('Incorrect number of selective losses')
        for event, delivery in zip(events, dropped):
            mid = event['message_id']
            if (int(delivery['message_id']) != mid or delivery['type'] != expected_type
                    or int(delivery['tick']) != event['tick'] or int(delivery['task_id']) != case.fault.task_id
                    or json.loads(json.dumps(literal_eval(by_id[mid]['payload']))) != event['before']['payload']
                    or event['after']['delivered']):
                raise ValueError('Loss is inconsistent with the sent message')
    elif kind == 'worker_crash':
        event, = events
        task, = [t for t in event['before']['computations'] if t['id'] == case.fault.task_id]
        if (event['agent'] != case.fault.worker or event['tick'] != task['started_at'] + case.fault.crash_delay
                or not task['started_at'] < event['tick'] < task['started_at'] + task['duration']
                or task['id'] not in event['after']['lost_tasks']
                or any(row['sender'] == event['agent'] and int(row['time']) >= event['tick'] for row in sent)):
            raise ValueError('Crash did not interrupt a running computation')
    elif kind == 'message_duplication':
        event, = events
        mid = event['message_id']
        transitions = [(r['delivery'], int(r['tick'])) for r in transport if int(r['message_id']) == mid]
        if (transitions != [('delivered', event['tick']), ('duplicate', event['tick'] + 1)]
                or event['before']['message'] != event['after']['message']
                or by_id[mid]['type'] != case.fault.duplicate_type
                or int(by_id[mid]['task_id']) != case.fault.task_id):
            raise ValueError('Duplicate did not preserve the original message')
    elif kind == 'false_report':
        for event in events:
            sent_row = by_id[event['message_id']]
            modified, original = event['after']['payload'], event['before']['resources']
            if (sent_row['sender'] != case.fault.worker or sent_row['type'] != event['after']['type']
                    or original['cpu_used'] <= 0 or original['ram_used'] <= 0
                    or modified['cpu_used'] != 0 or modified['ram_used'] != 0
                    or json.loads(json.dumps(literal_eval(sent_row['payload']))) != modified
                    or original['running_attempts'] != modified['running_attempts']):
                raise ValueError('False report does not match the configured disturbance')


def attempt_table(sent, tasks, state) -> list[dict]:
    """Join exported attempt IDs with physical starts and completions."""
    protected = state.get('protection', {})
    assignments = {a['attempt']: a for a in protected.get('assignments', [])}
    executions = {e['attempt']: e for e in protected.get('executions', [])}
    attempts = {}
    latest = {}
    for row in sent:
        kind = row['type']
        if kind not in {'TASK_OFFER', 'TASK_ACCEPT', 'TASK_COMPLETE', 'TASK_RESULT',
                        'TASK_COMPLETE_ACK', 'ATTEMPT_QUERY', 'ATTEMPT_STATUS'}:
            continue
        payload = literal_eval(row['payload'])
        tid, tick = int(row['task_id']), int(row['time'])
        aid = payload.get('attempt')
        if kind == 'TASK_OFFER':
            if aid is None or aid in attempts:
                raise ValueError('Missing or repeated outbound offer ID')
            attempts[aid] = {'attempt': aid, 'task': tid, 'worker': row['receiver'], 'offer_tick': tick,
                             'starts': [], 'completion_sends': [], 'result_sends': []}
            continue
        if aid is None:
            if not protected and kind == 'TASK_COMPLETE':
                aid = latest.get((tid, row['sender']))
            elif not protected and kind == 'TASK_RESULT':
                aid = latest.get((tid, payload['worker']))
        record = attempts.get(aid)
        worker = (row['sender'] if kind in ('TASK_ACCEPT', 'TASK_COMPLETE', 'ATTEMPT_STATUS') else
                  payload.get('worker') if kind == 'TASK_RESULT' else row['receiver'])
        if record is None or (record['task'], record['worker']) != (tid, worker):
            raise ValueError(f'Attempt mismatch for {kind} #{row["id"]}')
        if kind == 'TASK_ACCEPT':
            record['starts'].append(tick)
            latest[tid, worker] = aid
        elif kind == 'TASK_COMPLETE':
            if not record['starts']:
                raise ValueError('Completion without physical start')
            record['completion_sends'].append(tick)
        elif kind == 'TASK_RESULT':
            record['result_sends'].append(tick)
    observed_starts, observed_completions = Counter(), Counter()
    for aid, record in attempts.items():
        execution = executions.get(aid)
        if protected:
            assignment = assignments[aid]
            if (assignment['task'], assignment['worker'], assignment['sent_at']) != (
                    record['task'], record['worker'], record['offer_tick']):
                raise ValueError('Inconsistent assignment ledger')
            if record['starts'] != (execution['starts'] if execution else []):
                raise ValueError('Inconsistent execution ledger')
            finished = execution['finished_at'] if execution else None
        else:
            sends = record['completion_sends']
            finished = sends[0] if sends else None
        if finished is not None and (not record['completion_sends'] or finished != record['completion_sends'][0]):
            raise ValueError('Physical finish does not match the initial completion send')
        record['finished_at'] = finished
        record['coordinator_phase'] = assignments[aid]['phase'] if protected else None
        record['crashed'] = (str(record['task']) in state['lost_tasks'] and record['worker'] in state['offline_workers']
                             and bool(record['starts']) and finished is None)
        observed_starts[record['task']] += len(record['starts'])
        observed_completions[record['task']] += finished is not None
        for key in ('starts', 'completion_sends', 'result_sends'):
            record[key] = json.dumps(record[key])
    for row in tasks:
        tid = int(row['id'])
        if (observed_starts[tid], observed_completions[tid]) != (int(row['starts']), int(row['completions'])):
            raise ValueError(f'Attempt counters differ for task {tid}')
    for aid, assignment in assignments.items():
        if aid not in attempts:
            if assignment['sent_at'] is not None:
                raise ValueError('Dispatched assignment absent from trace')
            attempts[aid] = {'attempt': aid, 'task': assignment['task'], 'worker': assignment['worker'],
                             'offer_tick': None, 'starts': '[]', 'completion_sends': '[]',
                             'result_sends': '[]', 'finished_at': None, 'coordinator_phase': assignment['phase'],
                             'crashed': False}
    return list(attempts.values())


def assert_case_outcome(case, result, metrics) -> None:
    if case.variant.startswith('c1_'):
        if result.observation.protection['window'] != 16 or metrics['unique_delivered'] != 3:
            raise ValueError('Incorrect outcome under budget constraint')
        if case.fault.kind == 'none' and any(metrics[key] for key in
                ('collection_timeouts', 'offer_timeouts', 'completion_timeouts', 'probe_timeouts',
                 'unavailability_suspicions', 'recovery_starts', 'sanctions_applied')):
            raise ValueError('False recovery in the healthy control')
    if case.variant.startswith('c2_'):
        losses = case.fault.delivery_drop_limit
        expected = (1, 1 if losses < 3 else 0, min(losses, 2), int(losses == 3))
        actual = (result.completions[1], result.deliveries[1], metrics['delivery_retransmissions'],
                  metrics['delivery_limits_exhausted'])
        if actual != expected or (metrics['run_status'] == 'horizon_reached') != (losses == 3):
            raise ValueError('Incorrect delivery retry outcome')
    if case.variant == 'c3_protected':
        state = result.observation.protection
        if (result.deliveries[1] or result.deliveries[2] != 1 or result.deliveries[3] != 1
                or metrics['run_status'] != 'failed' or state['round_counts'].get(1) != MAX_ROUNDS
                or state['failed'].get(1) != 'round_limit_or_no_reachable_worker'
                or metrics['rounds_open'] or metrics['reservations_open']):
            raise ValueError('Incorrect terminal outcome for the W3-only task')
    if case.variant.startswith('c4_'):
        tid = case.fault.task_id
        if (result.starts[tid] != 1 or result.deliveries[tid] != 1 or metrics['delivery_retransmissions'] != 1
                or metrics['open_delivery_obligations'] or (tid == 3 and metrics['stop_tick'] <= metrics['last_result_at'])):
            raise ValueError('ACK recovery did not settle the original attempt')


def write_case(case: Case, result, directory: Path) -> tuple[dict, bool]:
    metrics = write_run(directory, result, case.scenario, 'aging', case.capacity, PARALLEL,
                        BASELINE_ALPHA, True, case.fault, case.horizon)
    verify_trace(directory, case.mode)
    reference = archive_reference(case)
    if reference is not None:
        for artifact in directory.iterdir():
            if artifact.read_bytes() != (reference / artifact.name).read_bytes():
                raise ValueError(f'Archived stage 1 mismatch: {reference}/{artifact.name}')
    sent = read_csv(directory / f'{case.mode}_messages.csv')
    tasks = read_csv(directory / 'tasks.csv')
    fields = ('id', 'cpu', 'ram', 'duration', 'priority', 'deadline', 'arrival')
    if [tuple(int(row[key]) for key in fields) for row in tasks] != [
            tuple(getattr(task, key) for key in fields) for task in input_tasks(case.scenario)]:
        raise ValueError('Input workload differs from the exported tasks')
    state = json.loads((directory / 'run_state.json').read_text(encoding='utf-8'))
    faults = [json.loads(line) for line in (directory / 'faults.jsonl').read_text(encoding='utf-8').splitlines()]
    transport = read_csv(directory / 'transport.csv')
    audit_fault(case, faults, sent, transport)
    write_rows(directory / 'attempts.csv', attempt_table(sent, tasks, state))
    assert_case_outcome(case, result, metrics)
    message_counts = Counter(row['type'] for row in sent)
    legacy_open = ((state['coordinator_accepts'].keys() - state['coordinator_completions'].keys())
                   | {tid for tid, record in state['rounds'].items() if record['phase'] == 'offered'})
    protection_state = state.get('protection')
    return {
        'series': case.series, 'variant': case.variant, 'protocol': case.mode,
        **metrics, 'protections': metrics.get('protections', 'none'),
        'fault_worker': case.fault.worker if case.fault.kind in ('worker_crash', 'false_report') else None,
        'crash_delay': case.fault.crash_delay if case.fault.kind == 'worker_crash' else None,
        'planned_losses': case.fault.delivery_drop_limit if case.fault.kind in ('message_loss', 'ack_loss') else None,
        'completed_share': rate(metrics['completed'], metrics['arrived']),
        'delivered_share': rate(metrics['unique_delivered'], metrics['arrived']),
        'physical_attempt_starts': sum(int(task['starts']) for task in tasks),
        'physical_attempt_completions': sum(int(task['completions']) for task in tasks),
        'erroneous_repeat_starts': metrics.get('erroneous_repeat_starts', metrics['repeat_starts']),
        'logical_result_operations': sum(int(task['deliveries']) for task in tasks),
        'result_message_deliveries': sum(row['type'] == 'TASK_RESULT'
                                         and row['delivery'] in ('delivered', 'duplicate') for row in transport),
        'attempt_queries_sent': message_counts['ATTEMPT_QUERY'],
        'open_assignments': metrics.get('open_assignments', len(legacy_open)),
        'round_limit_exhausted_tasks': (sum(protection_state['round_counts'].get(tid, 0) >= MAX_ROUNDS
                                            for tid in protection_state['failed'])
                                        if 'recovery' in case.defenses else None),
        'task_1_computations': result.completions[1],
        'task_1_delivered': int(bool(result.deliveries[1])),
        'window': result.observation.protection.get('window') if 'recovery' in case.defenses else None,
        'run_path': (Path('runs') / case.path()).as_posix(),
    }, reference is not None


def compare_at_119(case, full, directory) -> bool:
    if not case.variant.startswith('c1_') or full.finish_time <= 119:
        return False
    prefix = simulate(replace(case, horizon=120))
    if (prefix.messages != [msg for msg in full.messages if msg.time <= 119]
            or prefix.events != [e for e in full.events if int(e.split()[0][2:]) <= 119]
            or prefix.observation.transport != [r for r in full.observation.transport if r['tick'] <= 119]
            or prefix.observation.fault_events != [r for r in full.observation.fault_events if r['tick'] <= 119]):
        raise ValueError('Checkpoint does not match the full run prefix')
    write_run(directory / 'checkpoint_119', prefix, case.scenario, 'aging', case.capacity, PARALLEL,
              BASELINE_ALPHA, True, case.fault, 120)
    verify_trace(directory / 'checkpoint_119', case.mode)
    return True


def study_tables(output: Path, rows: dict[str, list[dict]]) -> None:
    tables = output / 'tables'
    tables.mkdir()
    a_index = {(r['scenario'], r['protocol'], r['variant']): r for r in rows['A']}
    comparisons = ('unique_delivered', 'makespan', 'messages_total', 'offer_resource_rejections',
                   'repeat_starts', 'repeat_result_processing', 'task_recovery_ticks')
    for row in rows['B']:
        variant, scenario, mode = (row[key] for key in ('variant', 'scenario', 'protocol'))
        unprotected = a_index[scenario, mode, 'B']
        full = a_index[scenario, mode, 'C']
        if variant in ('duplicate_offer', 'duplicate_complete'):
            legacy, = read_csv(LAB / 'results/baseline/diagnostics' / variant / mode / 'metrics.csv')
            unprotected = {key: int(legacy[key]) if legacy.get(key) else None for key in comparisons}
            full = {}  # Series A duplicates TASK_RESULT only.
        for key in comparisons:
            row[f'unprotected_{key}'] = unprotected.get(key)
            row[f'full_{key}'] = full.get(key)
    identity = ('variant', 'scenario', 'protocol', 'fault', 'protections', 'coordinator_capacity',
                'max_negotiations', 'horizon', 'planned_losses', 'target_task', 'duplication_target')
    outcomes = ('arrived', 'completed', 'unique_delivered', 'completed_share', 'delivered_share',
                'unfinished_computations', 'without_client_result', 'run_status', 'stop_reason',
                'makespan', 'last_result_at', 'stop_tick', 'messages_total', 'resource_violations')
    explanations = ('detection_ticks', 'task_recovery_ticks', 'new_work_recovery_ticks',
                    'offer_resource_rejections', 'recovery_starts', 'erroneous_repeat_starts',
                    'repeat_result_processing', 'delivery_acks_sent', 'delivery_retransmissions',
                    'delivery_limits_exhausted', 'round_limit_exhausted_tasks',
                    'contradictory_reports', 'ignored_duplicate_operations',
                    'terminal_failed_tasks', 'task_1_computations', 'task_1_delivered',
                    'rounds_open', 'reservations_open', 'open_assignments', 'open_delivery_obligations')
    for series, group in rows.items():
        write_rows(output / f'series_{series}.csv', group)
        extra = tuple(f'{p}_{key}' for p in ('unprotected', 'full') for key in comparisons) if series == 'B' else ()
        columns = identity + outcomes + explanations + extra
        write_rows(tables / f'series_{series}.csv', [{key: r.get(key) for key in columns} for r in group])
    overhead = []
    for scenario, mode in product(FAULTS, MODES):
        a, d = (a_index[scenario, mode, label] for label in ('A', 'D'))
        overhead.append({
            'scenario': scenario, 'protocol': mode, 'K': CAPACITY, 'P': PARALLEL, 'horizon': BASELINE_HORIZON,
            'messages_A': a['messages_total'], 'messages_D': d['messages_total'],
            'messages_delta': d['messages_total'] - a['messages_total'],
            'messages_delta_pct': round(100 * (d['messages_total'] - a['messages_total']) / a['messages_total'], 4),
            'makespan_A': a['makespan'], 'makespan_D': d['makespan'], 'makespan_delta': d['makespan'] - a['makespan'],
            'acks': d['delivery_acks_sent'],
        })
    write_rows(tables / 'healthy_overhead.csv', overhead)
    write_rows(output / 'all_runs.csv', [row for group in rows.values() for row in group])


def run_study(output: Path) -> None:
    if output.exists() and any(output.iterdir()):
        raise ValueError(f'Use a new or empty output directory: {output}')
    output.mkdir(parents=True, exist_ok=True)
    plan = study_plan()
    expected = {'A': 32, 'B': 12, 'C': 20}
    if Counter(case.series for case in plan) != expected or len(set(plan)) != 64:
        raise ValueError('Incomplete or duplicate configurations within a series')
    rows = {series: [] for series in expected}
    matches = Counter()
    checkpoints = []
    c1_stop_ticks = {}
    for case in plan:
        result = simulate(case)
        directory = output / 'runs' / case.path()
        row, matched = write_case(case, result, directory)
        if matched:
            matches[case.series] += 1
        if compare_at_119(case, result, directory):
            checkpoints.append(case.path().as_posix())
        if case.variant.startswith('c1_'):
            c1_stop_ticks[case.path().as_posix()] = result.finish_time
        rows[case.series].append(row)
    for mode in MODES:
        isolated = output / 'runs/B/reliable_only/message_loss' / mode
        repeated_plan = output / 'runs/C/c2_loss_1/message_loss' / mode
        for name in ('metrics.csv', 'tasks.csv', 'transport.csv', 'faults.jsonl', 'attempts.csv',
                     f'{mode}_events.txt', f'{mode}_messages.csv'):
            if (isolated / name).read_bytes() != (repeated_plan / name).read_bytes():
                raise ValueError(f'Single-loss diagnostic differs between B and C2: {mode}/{name}')
    study_tables(output, rows)
    verification = {'series_counts': expected, 'verified_by_exported_traces': len(plan),
                    'stage1_byte_matches': dict(matches), 'single_loss_B_C2_matches': len(MODES),
                    'checkpoint_119_verified': checkpoints, 'c1_stop_ticks': c1_stop_ticks}
    parameters = {
        'alpha': BASELINE_ALPHA, 'policy': 'aging', 'reservation': True, 'P': PARALLEL,
        'max_rounds': MAX_ROUNDS, 'max_retransmissions': MAX_RETRANSMISSIONS,
        'sanction_threshold': SANCTION_THRESHOLD, 'sanction_ticks': SANCTION_TICKS,
        'workers': [asdict(worker) for worker in DEFAULT_WORKERS],
        'inputs': {name: [asdict(task) for task in input_tasks(name)] for name in (*FAULTS, UNRECOVERABLE)},
        'cases': [asdict(case) for case in plan],
        'source_sha256': {name: sha256((LAB / name).read_bytes()).hexdigest() for name in
                          ('agents.py', 'models.py', 'experiments.py', 'simulation.py', 'protections.py',
                           'reservations.py', 'faults.py', 'reliability_scenarios.py', 'run_baseline.py', 'run_study.py')},
    }
    for name, data in (('parameters', parameters), ('verification', verification)):
        (output / f'{name}.json').write_text(json.dumps(data, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(verification, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=LAB / 'results/final')
    run_study(parser.parse_args().output)


if __name__ == '__main__':
    main()
