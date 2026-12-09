from collections import deque
from dataops_engine.orchestration.task import Task


class DAG:
    def __init__(self, name: str):
        if not name or not name.strip():
            raise ValueError("DAG name must be a non-empty string")
        self.name = name
        self._tasks: dict[str, Task] = {}

    def add_task(self, task: Task) -> None:
        if task.name in self._tasks:
            raise ValueError(f"Duplicate task name: {task.name}")
        self._tasks[task.name] = task

    @property
    def tasks(self) -> dict[str, Task]:
        return dict(self._tasks)

    def validate(self) -> None:
        for task in self._tasks.values():
            missing = set(task.dependencies) - self._tasks.keys()
            if missing:
                raise ValueError(
                    f"Task '{task.name}' has unknown dependencies: {sorted(missing)}"
                )
        self.topological_order()

    def topological_order(self) -> list[str]:
        indegree = {name: len(task.dependencies) for name, task in self._tasks.items()}
        children = {name: [] for name in self._tasks}
        for name, task in self._tasks.items():
            for dependency in task.dependencies:
                if dependency in children:
                    children[dependency].append(name)
        ready = deque(name for name in self._tasks if indegree[name] == 0)
        ordered: list[str] = []
        while ready:
            current = ready.popleft()
            ordered.append(current)
            for child in children[current]:
                indegree[child] -= 1
                if indegree[child] == 0:
                    ready.append(child)
        if len(ordered) != len(self._tasks):
            raise ValueError("DAG contains a dependency cycle")
        return ordered
