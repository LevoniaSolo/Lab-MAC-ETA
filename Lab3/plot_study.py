"""Draw the six final Lab 3 figures from the study CSV files."""

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import MaxNLocator


LAB = Path(__file__).resolve().parent
POLICIES = {'fifo': 'FIFO', 'static': 'Static', 'aging': 'Aging'}
POLICY_COLORS = {'fifo': '#4C78A8', 'static': '#E07B39', 'aging': '#38866C'}
RESERVATIONS = {'off': 'выкл.', 'on': 'вкл.'}
RES_COLORS = {'off': '#55718D', 'on': '#B56942'}
PROTOCOL_COLORS = {'central': '#4C78A8', 'cnp': '#E07B39'}
SCENARIOS = ('mixed', 'starvation', 'contention')
CONTROLS = (('5', '4'), ('100', '4'), ('100', '1'))


def read_rows(path: Path) -> list[dict]:
    with path.open(newline='', encoding='utf-8') as handle:
        return list(csv.DictReader(handle))


def index(rows: list[dict], *fields: str) -> dict:
    return {tuple(row[field] for field in fields): row for row in rows}


def save(fig, directory: Path, name: str) -> None:
    fig.savefig(directory / name, dpi=180, bbox_inches='tight')
    plt.close(fig)


def plot_waits(rows: list[dict], scenario: str, directory: Path, name: str) -> None:
    data = index([r for r in rows if r['scenario'] == scenario],
                 'protocol', 'reservation', 'policy')
    priorities = [p for p in (1, 2, 3) if next(iter(data.values()))[f'tasks_p{p}'] != '0']
    fig, axes = plt.subplots(2, 2, figsize=(10, 6.9), sharey=True, layout='constrained')
    for i, protocol in enumerate(PROTOCOL_COLORS):
        for j, (reservation, label) in enumerate(RESERVATIONS.items()):
            ax = axes[i, j]
            for k, policy in enumerate(POLICIES):
                row = data[protocol, reservation, policy]
                ax.bar([p + (k - 1) * 0.23 for p in range(len(priorities))],
                       [float(row[f'avg_wait_p{p}']) for p in priorities],
                       width=0.21, color=POLICY_COLORS[policy])
            ax.set(xticks=range(len(priorities)), xticklabels=[f'P{p}' for p in priorities],
                   title=f'{protocol} · резервирование {label}')
            if j == 0:
                ax.set_ylabel('Среднее ожидание, такты')
            ax.grid(axis='y', alpha=0.24)
            ax.set_axisbelow(True)
    handles = [Patch(color=POLICY_COLORS[p], label=name) for p, name in POLICIES.items()]
    fig.legend(handles=handles, loc='outside lower center', ncol=3, frameon=False)
    fig.suptitle(f'{scenario} · ожидание по исходным приоритетам')
    save(fig, directory, name)


def plot_alpha(rows: list[dict], directory: Path) -> None:
    fig, axes = plt.subplots(2, 2, figsize=(10.4, 7.1), layout='constrained')
    styles = {'off': '--', 'on': '-'}
    colors = {1: '#4C78A8', 3: '#B56942'}
    for i, scenario in enumerate(('mixed', 'starvation')):
        for reservation, style in styles.items():
            group = sorted((r for r in rows if r['scenario'] == scenario and r['reservation'] == reservation),
                           key=lambda row: float(row['alpha']))
            alphas = [float(r['alpha']) for r in group]
            for p, color in colors.items():
                axes[i, 0].plot(alphas, [float(r[f'avg_wait_p{p}']) for r in group],
                                style, marker='o', color=color)
            axes[i, 1].plot(alphas, [float(r['jain_index']) for r in group],
                            style, marker='o', color='#38866C')
        axes[i, 0].set(title=f'{scenario} · ожидание', ylabel='Среднее ожидание, такты', ylim=(0, None))
        axes[i, 1].set(title=f'{scenario} · равномерность', ylabel='Индекс Джейна', ylim=(0, 1))
        for ax in axes[i]:
            ax.set(xlabel='α, приоритет за такт', xticks=alphas,
                   xticklabels=['0', '0,05', '0,1', '0,2', '0,5'])
            ax.grid(alpha=0.24)
    handles = [Line2D([], [], color=c, label=f'P{p}') for p, c in colors.items()]
    handles += [Line2D([], [], color='#38866C', label='Джейн')]
    handles += [Line2D([], [], color='#333333', linestyle=style, label=f'рез. {RESERVATIONS[r]}')
                for r, style in styles.items()]
    fig.legend(handles=handles, loc='outside lower center', ncol=5, frameon=False)
    fig.suptitle('Чувствительность к коэффициенту старения · central')
    save(fig, directory, '03_aging_sensitivity.png')


def control_bars(ax, rows: list[dict], metric: str) -> None:
    data = index(rows, 'K', 'P', 'reservation', 'protocol')
    both_equal = all(data[k, p, r, 'central'][metric] == data[k, p, r, 'cnp'][metric]
                     for k, p in CONTROLS for r in RESERVATIONS)
    if not both_equal:
        raise ValueError(f'Protocols differ on plotted contention metric: {metric}')
    for i, reservation in enumerate(RESERVATIONS):
        values = [int(data[k, p, reservation, 'central'][metric]) for k, p in CONTROLS]
        bars = ax.bar([j + (i - 0.5) * 0.34 for j in range(len(CONTROLS))],
                      values, width=0.31, color=RES_COLORS[reservation])
        ax.bar_label(bars, padding=3, fontsize=9)
    ax.set_xticks(range(len(CONTROLS)), [f'K={k}\nP={p}' for k, p in CONTROLS])
    ax.yaxis.set_major_locator(MaxNLocator(integer=True))
    ax.set_axisbelow(True)
    ax.grid(axis='y', alpha=0.24)
    ax.margins(y=0.15)


def plot_controls(rows: list[dict], directory: Path) -> None:
    handles = [Patch(color=RES_COLORS[r], label=f'Резервирование {label}')
               for r, label in RESERVATIONS.items()]
    fig, ax = plt.subplots(figsize=(7.6, 4.5), layout='constrained')
    control_bars(ax, rows, 'offer_resource_rejections')
    ax.set_ylabel('Число отказов TASK_OFFER')
    fig.legend(handles=handles, loc='outside lower center', ncol=2, frameon=False)
    fig.suptitle('Окончательные отказы · contention, central и CNP')
    save(fig, directory, '04_offer_rejections.png')

    fig, axes = plt.subplots(1, 3, figsize=(12.1, 4.5), layout='constrained')
    for ax, metric, title in zip(axes, ('messages_total', 'retry_rounds', 'makespan'),
                                 ('Сообщения, шт.', 'Повторные раунды, шт.', 'Последний результат, такт')):
        control_bars(ax, rows, metric)
        ax.set_title(title)
    fig.legend(handles=handles, loc='outside lower center', ncol=2, frameon=False)
    fig.suptitle('Коммуникации и время обслуживания · contention, central и CNP')
    save(fig, directory, '05_coordination_cost.png')


def plot_joint(rows: list[dict], directory: Path) -> None:
    data = index(rows, 'scenario', 'protocol', 'policy', 'reservation')
    fig, axes = plt.subplots(3, 2, figsize=(12, 8.6), sharex=True, layout='constrained')
    settings = [(policy, reservation) for policy in POLICIES for reservation in RESERVATIONS]
    for i, scenario in enumerate(SCENARIOS):
        for j, (metric, label) in enumerate((('makespan', 'Последний результат, такт'),
                                             ('jain_index', 'Индекс Джейна'))):
            ax = axes[i, j]
            for k, (protocol, color) in enumerate(PROTOCOL_COLORS.items()):
                points = [float(data[(scenario, protocol, *setting)][metric]) for setting in settings]
                ax.bar([n + (k - 0.5) * 0.34 for n in range(len(settings))],
                       points, width=0.31, color=color)
            ax.set(title=f'{scenario} · {label}', ylim=(0, 1 if j else None))
            ax.set_axisbelow(True)
            ax.grid(axis='y', alpha=0.24)
    for ax in axes[-1]:
        ax.set_xticks(range(len(settings)), [f'{POLICIES[p]}\nрез. {RESERVATIONS[r]}' for p, r in settings])
    handles = [Patch(color=c, label=p) for p, c in PROTOCOL_COLORS.items()]
    fig.legend(handles=handles, loc='outside lower center', ncol=2, frameon=False)
    fig.suptitle('Совместное влияние политики и резервирования')
    save(fig, directory, '06_joint_comparison.png')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--results', type=Path, default=LAB / 'results/final')
    args = parser.parse_args()
    directory = args.results / 'figures'
    directory.mkdir(parents=True, exist_ok=True)
    series = {letter: read_rows(args.results / f'series_{letter}.csv') for letter in 'ABC'}
    plot_waits(series['A'], 'starvation', directory, '01_starvation_wait.png')
    plot_waits(series['A'], 'mixed', directory, '02_mixed_wait.png')
    plot_alpha(series['B'], directory)
    plot_controls(series['C'], directory)
    plot_joint(series['A'], directory)


if __name__ == '__main__':
    main()
