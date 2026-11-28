import argparse
from math import isfinite
from pathlib import Path

from agents import DEFAULT_AGING_ALPHA, QUEUE_POLICIES
from experiments import compare, summary, workload, write_rows, write_run
from scenarios import SCENARIOS, conflict_workload
from simulation import Simulation


def main():
    parser = argparse.ArgumentParser(description='Multi-agent computing resource simulator (Lab 3)')
    parser.add_argument('--mode', choices=('central', 'cnp', 'compare'), default='compare')
    parser.add_argument('--scenario', choices=('standard', *SCENARIOS), default='standard')
    parser.add_argument('--policy', choices=QUEUE_POLICIES, default='static')
    parser.add_argument('--aging-alpha', type=float, default=DEFAULT_AGING_ALPHA,
                        help='Nonnegative priority increase per waiting tick (default: 0.2)')
    parser.add_argument('--reservation', choices=('on', 'off'), default='off',
                        help='Coordinator resource reservation (default: off)')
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
    if args.capacity <= 0 or args.parallel <= 0:
        parser.error('--capacity and --parallel must be positive')
    standard = args.scenario == 'standard'
    if not standard and any(value is not None for value in (args.count, args.seed, args.interval)):
        parser.error('--count, --seed and --interval apply only to the standard scenario')
    count = 20 if args.count is None else args.count
    seed = 11 if args.seed is None else args.seed
    interval = 3 if args.interval is None else args.interval
    if count <= 0 or interval < 0:
        parser.error('--count must be positive and --interval nonnegative')

    reservation = args.reservation == 'on'
    output = args.output or (
        Path('results/stage2/adhoc') / args.scenario / args.policy / f'reservation-{args.reservation}'
    )
    if standard and args.mode == 'compare':
        rows = compare(count=count, seeds=(seed, seed + 1, seed + 2), output=output,
                       coordinator_capacity=args.capacity, max_negotiations=args.parallel,
                       policy=args.policy, aging_alpha=args.aging_alpha, reservation=reservation)
        summary(rows)
        print(f'\nFull results: {output / "metrics.csv"}')
        return

    modes = ('central', 'cnp') if args.mode == 'compare' else (args.mode,)
    specs = workload(count, seed, interval) if standard else conflict_workload(args.scenario)
    rows = []
    for mode in modes:
        directory = output
        if args.mode == 'compare' or (args.output is None and not standard):
            directory = output / mode
        result = Simulation(specs, mode, verbose=args.verbose, coordinator_capacity=args.capacity,
                            max_negotiations=args.parallel, policy=args.policy,
                            aging_alpha=args.aging_alpha, reservation=reservation).run()
        metrics = write_run(directory, result, args.scenario, args.policy, args.capacity, args.parallel,
                            aging_alpha=args.aging_alpha, reservation=reservation)
        rows.append(metrics)
        print(f'\nMETRICS ({mode}, {args.policy}, {args.scenario})')
        for key, value in metrics.items():
            print(f'  {key}: {"n/a" if value is None else value}')
        print(f'Full results and logs: {directory}')
    if args.mode == 'compare':
        write_rows(output / 'metrics.csv', rows)


if __name__ == '__main__':
    main()
