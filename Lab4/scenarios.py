from models import TaskSpec


SCENARIOS = ('mixed', 'starvation', 'contention')


def conflict_workload(scenario: str) -> list[TaskSpec]:
    tasks: list[TaskSpec] = []

    def add(arrival: int, priority: int, cpu: int, ram: int, duration: int, slack: int) -> None:
        tasks.append(TaskSpec(
            id=len(tasks) + 1, cpu=cpu, ram=ram, duration=duration,
            priority=priority, deadline=arrival + duration + slack, arrival=arrival,
        ))

    if scenario == 'mixed':
        for arrival in range(0, 12, 2):
            add(arrival, 1, 9, 10, 9, 30)
            add(arrival, 2, 7, 10, 7, 30)
            add(arrival, 3, 9, 12, 6, 30)
    elif scenario == 'starvation':
        for _ in range(3):
            add(0, 1, 9, 12, 7, 30)
        for _ in range(6):
            add(0, 3, 9, 12, 5, 30)
        for arrival in range(2, 38, 2):
            add(arrival, 3, 9, 12, 5, 30)
    elif scenario == 'contention':
        for _ in range(4):
            add(0, 2, 9, 12, 12, 30)
    else:
        raise ValueError(f'Unknown conflict scenario: {scenario}')
    return tasks
