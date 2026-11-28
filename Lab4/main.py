import argparse
from math import isfinite
from pathlib import Path

from agents import QUEUE_POLICIES
from experiments import compare, summary, workload, write_rows, write_run
from faults import DIAGNOSTIC_FAULTS, DUPLICATED_TYPES, FAULTS, FaultPlan
from protections import PROTECTIONS
from reliability_scenarios import BASELINE_ALPHA, BASELINE_HORIZON, reliability_workload
from scenarios import SCENARIOS, conflict_workload
from simulation import Simulation


def main():
    parser = argparse.ArgumentParser(description='Multi-agent reliability simulator (Lab 4)')
    parser.add_argument('--mode', choices=('central', 'cnp', 'compare'), default='compare')
    parser.add_argument('--scenario', choices=('standard', *SCENARIOS, *FAULTS), default='standard')
    parser.add_argument('--fault', choices=('none', *FAULTS, *DIAGNOSTIC_FAULTS), default='none')
    parser.add_argument('--protect', action='append', choices=(*PROTECTIONS, 'all'), default=[],
                        help='Enable a protection. Repeat this option or use all.')
    parser.add_argument('--duplicate-type', choices=DUPLICATED_TYPES, default='TASK_RESULT')
    parser.add_argument('--fault-task', type=int, default=1, help='Target task ID (default: 1)')
    parser.add_argument('--horizon', type=int, default=BASELINE_HORIZON, help='Maximum observed ticks')
    parser.add_argument('--policy', choices=QUEUE_POLICIES, default='aging')
    parser.add_argument('--aging-alpha', type=float, default=BASELINE_ALPHA,
                        help='Nonnegative priority increase per waiting tick (default: 0.1)')
    parser.add_argument('--reservation', choices=('on', 'off'), default='on',
                        help='Coordinator resource reservation (default: on)')
    parser.add_argument('--count', type=int, help='Task count for standard workload (default: 20)')
    parser.add_argument('--seed', type=int, help='Seed for standard workload (default: 11)')
    parser.add_argument('--interval', type=int, help='Ticks between standard single-mode arrivals (default: 3)')
    parser.add_argument('--output', type=Path, help='Directory for results')
    parser.add_argument('--verbose', action='store_true')
    parser.add_argument('--capacity', type=int, default=5, help='Coordinator message operations per tick')
    parser.add_argument('--parallel', type=int, default=4, help='Maximum concurrent allocation negotiations')
    args = parser.parse_args()
    if not isfinite(args.aging_alpha) or args.aging_alpha < 0:
        parser.error('--aging-alpha must be finite and nonnegative')
    if min(args.capacity, args.parallel, args.horizon, args.fault_task) <= 0:
        parser.error('--capacity, --parallel, --horizon and --fault-task must be positive')
    standard = args.scenario == 'standard'
    if not standard and any(value is not None for value in (args.count, args.seed, args.interval)):
        parser.error('--count, --seed and --interval apply only to the standard scenario')
    count = 20 if args.count is None else args.count
    seed = 11 if args.seed is None else args.seed
    interval = 3 if args.interval is None else args.interval
    if count <= 0 or interval < 0:
        parser.error('--count must be positive and --interval nonnegative')

    reservation = args.reservation == 'on'
    protections = PROTECTIONS if 'all' in args.protect else tuple(sorted(set(args.protect)))
    if args.fault == 'ack_loss' and 'reliable_delivery' not in protections:
        parser.error('--fault ack_loss requires reliable_delivery')
    fault = FaultPlan(args.fault, task_id=args.fault_task, duplicate_type=args.duplicate_type)
    output = args.output or (
        Path('results/adhoc') / args.scenario / args.fault / args.policy / f'reservation-{args.reservation}'
    )
    if args.output is None and protections:
        output /= '+'.join(protections)
    if standard and args.mode == 'compare' and args.fault == 'none':
        rows = compare(count=count, seeds=(seed, seed + 1, seed + 2), output=output,
                       coordinator_capacity=args.capacity, max_negotiations=args.parallel,
                       policy=args.policy, aging_alpha=args.aging_alpha, reservation=reservation,
                       horizon=args.horizon, protections=protections)
        summary(rows)
        print(f'\nFull results: {output / "metrics.csv"}')
        return

    modes = ('central', 'cnp') if args.mode == 'compare' else (args.mode,)
    if standard:
        specs = workload(count, seed, interval)
    elif args.scenario in FAULTS:
        specs = reliability_workload(args.scenario)
    else:
        specs = conflict_workload(args.scenario)
    rows = []
    for mode in modes:
        directory = output
        if args.mode == 'compare' or (args.output is None and not standard):
            directory = output / mode
        result = Simulation(specs, mode, verbose=args.verbose, coordinator_capacity=args.capacity,
                            max_negotiations=args.parallel, policy=args.policy,
                            aging_alpha=args.aging_alpha, reservation=reservation,
                            fault_plan=fault, protections=protections).run(args.horizon)
        metrics = write_run(directory, result, args.scenario, args.policy, args.capacity, args.parallel,
                            aging_alpha=args.aging_alpha, reservation=reservation,
                            fault_plan=fault, horizon=args.horizon)
        rows.append(metrics)
        print(f'\nMETRICS ({mode}, {args.policy}, {args.scenario})')
        for key, value in metrics.items():
            print(f'  {key}: {"n/a" if value is None else value}')
        print(f'Full results and logs: {directory}')
    if args.mode == 'compare':
        write_rows(output / 'metrics.csv', rows)


if __name__ == '__main__':
    main()
