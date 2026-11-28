from models import TaskSpec

BASELINE_ALPHA = 0.1
BASELINE_HORIZON = 120

# Each row specifies arrival, CPU, RAM, duration and priority.
LOADS = {
    'worker_crash': ((0, 7, 10, 24, 2), (12, 7, 10, 8, 3), (14, 4, 8, 8, 1)),
    'message_loss': ((0, 2, 4, 6, 2), (12, 4, 8, 8, 3), (16, 2, 4, 6, 1)),
    'false_report': ((0, 7, 10, 26, 2), (10, 7, 10, 9, 3), (12, 7, 10, 8, 2),
                     (14, 7, 10, 8, 1), (23, 4, 8, 7, 3)),
    'message_duplication': ((0, 2, 4, 6, 2), (18, 4, 8, 8, 3)),
}


def reliability_workload(scenario: str) -> list[TaskSpec]:
    return [TaskSpec(tid, cpu, ram, duration, priority, arrival + duration + 30, arrival)
            for tid, (arrival, cpu, ram, duration, priority) in enumerate(LOADS[scenario], 1)]
