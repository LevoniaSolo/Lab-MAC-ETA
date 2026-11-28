"""Render six Russian-language figures from the verified Lab 4 tables."""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import MaxNLocator, PercentFormatter

from run_baseline import LAB, MODES, read_csv


SCENARIOS = {
    'worker_crash': 'Отказ W3', 'message_loss': 'Потеря\nсообщения',
    'false_report': 'Ложный\nснимок', 'message_duplication': 'Дубликат',
}
COLORS = ('#476D99', '#CC7244', '#348267', '#846B99')


def index(rows, *fields):
    return {tuple(row[key] for key in fields): row for row in rows}


def save(fig, output, name):
    fig.savefig(output / name, dpi=180, bbox_inches='tight')
    plt.close(fig)


def grid(ax):
    ax.set_axisbelow(True)
    ax.grid(axis='y', alpha=0.22)


def series_a(data, output):
    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.5), sharey=True, layout='constrained')
    for ax, mode in zip(axes, MODES):
        for i, (label, style) in enumerate((('B', 'Без защиты'), ('C', 'Все защиты'))):
            values = [float(data[s, mode, label]['delivered_share']) for s in SCENARIOS]
            bars = ax.bar([j + (i - 0.5) * 0.34 for j in range(4)], values,
                          width=0.31, color=COLORS[i + 1], label=style)
            ax.bar_label(bars, labels=[f'{v:.0%}' for v in values], padding=3)
        ax.set(title=mode, xticks=range(4), xticklabels=SCENARIOS.values(), ylim=(0, 1.12))
        ax.yaxis.set_major_formatter(PercentFormatter(xmax=1))
        grid(ax)
    axes[0].set_ylabel('Доля доставленных задач')
    fig.legend(*axes[0].get_legend_handles_labels(), loc='outside lower center', ncol=2, frameon=False)
    fig.suptitle('Доставка результатов при четырёх нарушениях')
    save(fig, output, '01_delivered_share.png')

    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.5), sharey=True, layout='constrained')
    for ax, mode in zip(axes, MODES):
        for i, label in enumerate('ABCD'):
            values = [int(data[s, mode, label]['messages_total']) for s in SCENARIOS]
            ax.bar([j + (i - 1.5) * 0.2 for j in range(4)], values,
                   width=0.18, color=COLORS[i], label=label)
        ax.set(title=mode, xticks=range(4), xticklabels=SCENARIOS.values())
        grid(ax)
    axes[0].set_ylabel('Отправлено сообщений, шт.')
    fig.legend(*axes[0].get_legend_handles_labels(), loc='outside lower center', ncol=4, frameon=False)
    fig.suptitle('Коммуникации в режимах A, B, C и D')
    save(fig, output, '03_communication.png')


def timeline(root, a, b, c, output):
    settings = (
        ('K=5 · Recovery', b['recovery_only', 'central']),
        ('K=5 · все защиты', a['worker_crash', 'central', 'C']),
        ('K=2 · все защиты', c['c1_worker_crash', 'central']),
    )
    labels = ('Отказ W3', 'Старт новой задачи', 'Недоступность по проверке', 'Повторный старт', 'Доставка')
    markers = ('x', '^', 's', 'D', 'o')
    colors = (*COLORS, '#333333')
    fig, ax = plt.subplots(figsize=(11.3, 4.2), layout='constrained')
    for i, (_, row) in enumerate(reversed(settings)):
        path = root / row['run_path']
        event = json.loads((path / 'faults.jsonl').read_text(encoding='utf-8').splitlines()[0])
        fault_tick = event['tick']
        attempts = read_csv(path / 'attempts.csv')
        start = next(json.loads(a['starts'])[0] for a in attempts
                     if a['task'] == '1' and a['worker'] != event['agent'] and json.loads(a['starts']))
        ticks = (fault_tick, fault_tick + int(row['new_work_recovery_ticks']),
                 fault_tick + int(row['detection_ticks']), start,
                 fault_tick + int(row['task_recovery_ticks']))
        ax.hlines(i, min(ticks), max(ticks), color='#B3BBC4')
        for j, (tick, color, marker) in enumerate(zip(ticks, colors, markers)):
            ax.scatter(tick, i, s=55, marker=marker, color=color, zorder=3)
            ax.annotate(str(tick), (tick, i), xytext=(0, 10 if j % 2 == 0 else -15),
                        textcoords='offset points', ha='center', fontsize=9)
    ax.set(xlim=(0, 122), ylim=(-0.55, 2.55), xlabel='Такт симуляции', yticks=range(3),
           yticklabels=[name for name, _ in reversed(settings)])
    ax.grid(axis='x', alpha=0.2)
    fig.suptitle('Восстановление после отказа W3 · central')
    handles = [Line2D([], [], marker=m, linestyle='none', color=color, label=label)
               for m, color, label in zip(markers, colors, labels)]
    fig.legend(handles=handles, loc='outside lower center', ncol=3, frameon=False)
    save(fig, output, '02_recovery_timeline.png')


def grouped_bars(ax, groups, datasets):
    for i, (label, values, color) in enumerate(datasets):
        offset = (i - (len(datasets) - 1) / 2) * 0.25
        bars = ax.bar([j + offset for j in range(len(groups))], values,
                      width=0.23, color=color, label=label)
        ax.bar_label(bars, padding=3, fontsize=9)
    ax.set_xticks(range(len(groups)), groups)
    ax.yaxis.set_major_locator(MaxNLocator(integer=True))
    ax.margins(y=0.18)
    grid(ax)
    ax.legend(frameon=False, fontsize=9)


def report_and_duplicates(a, b, output):
    fig, axes = plt.subplots(1, 2, figsize=(11.9, 4.6), layout='constrained')
    trusted = [a['false_report', 'central', 'B'], b['validation_only', 'central'],
               a['false_report', 'central', 'C']]
    decisions = [b[name, 'central'] for name in ('duplicate_result', 'duplicate_offer', 'duplicate_complete')]
    grouped_bars(axes[0], ('Без защиты', 'Validation', 'Все защиты'), (
        ('Подмены в транспорте', [int(r['fault_events']) for r in trusted], COLORS[0]),
        ('Отказы назначения', [int(r['offer_resource_rejections']) for r in trusted], COLORS[1]),
    ))
    for i, r in enumerate(trusted):
        if r['contradictory_reports']:
            axes[0].text(i, int(r['fault_events']) + 1.2, f"выявлено {r['contradictory_reports']}",
                         ha='center', fontsize=8)
    axes[0].set(title='Ложный снимок W3', ylabel='События, шт.', ylim=(0, 13))
    keys = ('repeat_result_processing', 'repeat_starts', 'repeat_result_processing')
    grouped_bars(axes[1], ('Результат', 'Оффер', 'Завершение'), (
        ('Без защиты', [int(r['unprotected_' + k]) for r, k in zip(decisions, keys)], COLORS[1]),
        ('Idempotency', [int(r[k]) for r, k in zip(decisions, keys)], COLORS[2]),
    ))
    axes[1].set(title='Дублирование трёх типов сообщений', ylabel='Ошибочные операции, шт.', ylim=(0, 1.35))
    fig.suptitle('Проверка снимков и идемпотентность · central')
    save(fig, output, '04_validation_and_idempotency.png')


def delivery(c, output):
    fig, axes = plt.subplots(1, 2, figsize=(11.2, 4.4), layout='constrained')
    rows = [c[f'c2_loss_{losses}', 'central'] for losses in (1, 2, 3)]
    groups = ('1 потеря', '2 потери', '3 потери')
    grouped_bars(axes[0], groups, (
        ('Отправки задачи 1', [int(r['delivery_retransmissions']) + 1 for r in rows], COLORS[0]),
        ('Потери', [int(r['lost_messages']) for r in rows], COLORS[1]),
        ('Повторы', [int(r['delivery_retransmissions']) for r in rows], COLORS[2]),
    ))
    axes[0].set(title='Передача TASK_COMPLETE', ylabel='Сообщения, шт.', ylim=(0, 4.1))
    grouped_bars(axes[1], groups, (
        ('Физические вычисления задачи 1', [int(r['task_1_computations']) for r in rows], COLORS[0]),
        ('Доставленные результаты задачи 1', [int(r['task_1_delivered']) for r in rows], COLORS[2]),
        ('Исчерпан лимит', [int(r['delivery_limits_exhausted']) for r in rows], COLORS[1]),
    ))
    axes[1].set(title='Выполнение и доставка', ylabel='События, шт.', ylim=(0, 1.55))
    fig.suptitle('Граница надёжной доставки при выборочных потерях · central')
    save(fig, output, '05_reliable_delivery_limits.png')


def bounds(a, c, overhead, output):
    fig, axes = plt.subplots(2, 2, figsize=(12, 7.5), layout='constrained')
    k2_none, k2_fault = (c[key, 'central'] for key in ('c1_none', 'c1_worker_crash'))
    k5_none, k5_fault = (a['worker_crash', 'central', key] for key in ('D', 'C'))
    grouped_bars(axes[0, 0], ('Исправный', 'Отказ W3'), (
        ('K=5', [int(r['makespan']) for r in (k5_none, k5_fault)], COLORS[0]),
        ('K=2', [int(r['makespan']) for r in (k2_none, k2_fault)], COLORS[1]),
    ))
    axes[0, 0].set(title='Успешное обслуживание · central', ylabel='Makespan, такты', ylim=(0, 130))
    grouped_bars(axes[1, 0], ('Новая задача', 'Недоступность', 'Восстановление'), tuple(
        (name, [int(row[key]) for key in ('new_work_recovery_ticks', 'detection_ticks', 'task_recovery_ticks')], color)
        for name, row, color in (('K=5', k5_fault, COLORS[0]), ('K=2', k2_fault, COLORS[1]))
    ))
    axes[1, 0].set(title='Этапы восстановления · central', ylabel='Такты после отказа', ylim=(0, 125))
    ax = axes[0, 1]
    for i, (variant, label) in enumerate((('control', 'Исправный'), ('unprotected', 'Отказ без защит'),
                                         ('protected', 'Отказ с защитами'))):
        row = c[f'c3_{variant}', 'central']
        good = bool(row['makespan'])
        value = int(row['makespan'] or row['stop_tick'])
        ax.scatter(value, i, marker='o' if good else 'X', color=COLORS[2] if good else COLORS[1], s=70)
        ax.annotate(f"{value} · {row['unique_delivered']}/3", (value, i),
                    xytext=(7, -3), textcoords='offset points', fontsize=9)
        ax.set_yticks(range(3), ['Исправный', 'Отказ без защит', 'Отказ с защитами'])
    ax.set(title='Задача, выполнимая только на W3', xlabel='Такт (подпись: такт · доставлено)',
           xlim=(0, 275), ylim=(-0.5, 2.5))
    ax.grid(axis='x', alpha=0.2)
    ax.legend(handles=[Line2D([], [], color=COLORS[2], marker='o', linestyle='none', label='Makespan'),
                       Line2D([], [], color=COLORS[1], marker='X', linestyle='none', label='Остановка с потерей')],
              loc='upper right', fontsize=8, frameon=False)
    indexed = index(overhead, 'scenario', 'protocol')
    grouped_bars(axes[1, 1], SCENARIOS.values(), tuple(
        (mode, [int(indexed[s, mode]['messages_delta']) for s in SCENARIOS], COLORS[i])
        for i, mode in enumerate(MODES)
    ))
    axes[1, 1].set(title='Стоимость защиты без сбоя (D − A)', ylabel='Дополнительные сообщения', ylim=(0, 6.2))
    fig.suptitle('Границы восстановления и стоимость защиты')
    save(fig, output, '06_recovery_bounds_and_overhead.png')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--results', type=Path, default=LAB / 'results/final')
    root = parser.parse_args().results
    output = root / 'figures'
    output.mkdir(parents=True, exist_ok=True)
    a = index(read_csv(root / 'series_A.csv'), 'scenario', 'protocol', 'variant')
    b = index(read_csv(root / 'series_B.csv'), 'variant', 'protocol')
    c = index(read_csv(root / 'series_C.csv'), 'variant', 'protocol')
    series_a(a, output)
    timeline(root, a, b, c, output)
    report_and_duplicates(a, b, output)
    delivery(c, output)
    bounds(a, c, read_csv(root / 'tables/healthy_overhead.csv'), output)


if __name__ == '__main__':
    main()
