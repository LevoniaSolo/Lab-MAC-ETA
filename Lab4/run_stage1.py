"""Run the 32 stage 1 configurations and the isolated protection diagnostics."""

import argparse
import json
from dataclasses import asdict
from itertools import product
from pathlib import Path

from experiments import write_rows
from faults import FAULTS, FaultPlan
from protections import MAX_RETRANSMISSIONS, MAX_ROUNDS, PROTECTIONS, SANCTION_THRESHOLD, SANCTION_TICKS
from reliability_scenarios import BASELINE_ALPHA, BASELINE_HORIZON, reliability_workload
from run_baseline import CAPACITY, LAB, MODES, PARALLEL, read_csv, run_case


def run_stage1(directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    rows, diagnostic_rows = [], []
    input_fields = ('id', 'arrival', 'cpu', 'ram', 'duration', 'priority', 'deadline')
    for scenario, mode in product(FAULTS, MODES):
        inputs = None
        for label, fault_name, protections in (
            ('A', 'none', ()), ('B', scenario, ()), ('C', scenario, PROTECTIONS), ('D', 'none', PROTECTIONS),
        ):
            output = directory / 'runs' / scenario / mode / label
            metrics = run_case(output, scenario, mode, FaultPlan(fault_name), protections=protections)
            rows.append({'configuration': label, 'protections': 'all' if protections else 'none', **{
                k: v for k, v in metrics.items() if k != 'protections'}})
            data = [tuple(row[key] for key in input_fields) for row in read_csv(output / 'tasks.csv')]
            if inputs is not None and inputs != data:
                raise ValueError(f'Inputs changed across configurations for {scenario}/{mode}')
            inputs = data
    variants = (
        ('recovery_only', 'worker_crash', FaultPlan('worker_crash'), ('recovery',)),
        ('reliable_only', 'message_loss', FaultPlan('message_loss'), ('reliable_delivery',)),
        ('recovery_and_reliable', 'message_loss', FaultPlan('message_loss'), ('recovery', 'reliable_delivery')),
        ('ack_loss_reliable_only', 'message_loss', FaultPlan('ack_loss'), ('reliable_delivery',)),
        ('ack_loss_last_task', 'message_loss', FaultPlan('ack_loss', task_id=3), ('reliable_delivery',)),
        ('duplicate_offer', 'message_duplication',
         FaultPlan('message_duplication', duplicate_type='TASK_OFFER'), ('idempotency',)),
        ('duplicate_complete', 'message_duplication',
         FaultPlan('message_duplication', duplicate_type='TASK_COMPLETE'), ('idempotency',)),
        ('validation_only', 'false_report', FaultPlan('false_report'), ('validation',)),
    )
    for mode in MODES:
        for label, scenario, fault, protections in variants:
            output = directory / 'diagnostics' / label / mode
            diagnostic_rows.append({'variant': label, **run_case(output, scenario, mode, fault,
                                                                 protections=protections)})
    write_rows(directory / 'summary.csv', rows)
    write_rows(directory / 'diagnostics.csv', diagnostic_rows)
    parameters = {'K': CAPACITY, 'P': PARALLEL, 'policy': 'aging', 'alpha': BASELINE_ALPHA,
                  'reservation': True, 'horizon': BASELINE_HORIZON, 'max_rounds': MAX_ROUNDS,
                  'max_retransmissions': MAX_RETRANSMISSIONS, 'sanction_threshold': SANCTION_THRESHOLD,
                  'sanction_ticks': SANCTION_TICKS,
                  'inputs': {scenario: [asdict(t) for t in reliability_workload(scenario)] for scenario in FAULTS},
                  'diagnostics': {label: {'plan': asdict(fault), 'protections': protections}
                                  for label, _, fault, protections in variants}}
    (directory / 'parameters.json').write_text(json.dumps(parameters, indent=2) + '\n', encoding='utf-8')
    print(f'Verified {len(rows)} main configurations and {len(diagnostic_rows)} diagnostics: {directory}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=LAB / 'results/stage1')
    run_stage1(parser.parse_args().output)


if __name__ == '__main__':
    main()
