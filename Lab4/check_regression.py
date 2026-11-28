"""Verify the disabled mode against archived Lab 4 and optional Lab 3 results."""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

from experiments import compare, write_run
from run_baseline import LAB, read_csv, run_baseline
from scenarios import conflict_workload
from simulation import Simulation


def match_csv(expected: Path, actual: Path) -> None:
    old, new = read_csv(expected), read_csv(actual)
    if old != [{key: row[key] for key in old[0]} for row in new]:
        raise ValueError(f'Legacy fields differ for {expected}')


def verify_stage0(directory: Path) -> None:
    baseline = LAB / 'results/baseline'
    run_baseline(directory)
    reference = {p.relative_to(baseline) for p in baseline.rglob('*') if p.is_file()}
    current = {p.relative_to(directory) for p in directory.rglob('*') if p.is_file()}
    if reference != current:
        raise ValueError('Stage 0 file list differs')
    for path in sorted(reference):
        if (baseline / path).read_bytes() != (directory / path).read_bytes():
            raise ValueError(f'Stage 0 file differs: {path}')
    print(f'Stage 0: {len(reference)} files match byte-for-byte across 26 runs.')


def verify_lab3(directory: Path, lab3: Path) -> None:
    final = lab3 / 'results/final'
    rows = read_csv(final / 'series_A.csv')
    if len(rows) != 36:
        raise ValueError('Expected 36 Lab 3 configurations')
    for row in rows:
        scenario, mode, policy, reservation = (row[k] for k in ('scenario', 'protocol', 'policy', 'reservation'))
        alpha = float(row['aging_alpha'])
        label = f'aging-{alpha:g}' if policy == 'aging' else policy
        relative = Path(scenario) / mode / label / ('reservation-' + reservation) / 'k5-p4'
        reference = final / 'runs/A' / relative
        target = directory / relative
        result = Simulation(conflict_workload(scenario), mode, policy=policy,
                            aging_alpha=alpha, reservation=reservation == 'on').run()
        write_run(target, result, scenario, policy, 5, 4, alpha, reservation == 'on')
        for name in ('metrics.csv', 'tasks.csv'):
            match_csv(reference / name, target / name)
        for name in (f'{mode}_events.txt', f'{mode}_messages.csv'):
            if (reference / name).read_bytes() != (target / name).read_bytes():
                raise ValueError(f'Lab 3 trace differs: {relative / name}')
    standard = directory / 'standard'
    compare(seeds=(11, 12, 13), output=standard)
    match_csv(lab3 / 'results/stage2/regression/standard/metrics.csv', standard / 'metrics.csv')
    print('Lab 3: legacy metrics and tasks match in 36 configurations, traces match byte-for-byte.')
    print('Lab 3: legacy metrics match in 18 standard configurations.')


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lab3', type=Path, help='Optional path to the archived Lab 3 for cross-lab checks')
    args = parser.parse_args()
    with TemporaryDirectory(prefix='mac-lab4-regression-') as scratch:
        directory = Path(scratch)
        verify_stage0(directory / 'stage0')
        if args.lab3 is not None:
            verify_lab3(directory / 'lab3', args.lab3)


if __name__ == '__main__':
    main()
