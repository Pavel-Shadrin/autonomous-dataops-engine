from dataclasses import dataclass
from time import perf_counter
from typing import Any

from dataops_engine.orchestration.context import TaskContext
from dataops_engine.orchestration.task import Task
from dataops_engine.recovery.policy import RetryPolicy


@dataclass
class TaskOutcome:
    task_name: str
    value: Any = None
    error: str | None = None
    attempts: int = 0
    duration_seconds: float = 0.0

    @property
    def succeeded(self) -> bool:
        return self.error is None


def execute_task(task: Task, context: TaskContext) -> TaskOutcome:
    started = perf_counter()
    policy = RetryPolicy(task.max_retries, task.retry_delay)
    value, attempts, error = policy.execute(lambda: task.operation(context))
    return TaskOutcome(
        task_name=task.name,
        value=value,
        error=None if error is None else f"{type(error).__name__}: {error}",
        attempts=attempts,
        duration_seconds=perf_counter() - started,
    )
