from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

from dataops_engine.orchestration.context import TaskContext

TaskOperation = Callable[[TaskContext], Any]


@dataclass(frozen=True)
class Task:
    name: str
    operation: TaskOperation
    dependencies: tuple[str, ...] = field(default_factory=tuple)
    max_retries: int = 0
    retry_delay: float = 0.0
    tags: tuple[str, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise ValueError("Task name must be a non-empty string")
        if not callable(self.operation):
            raise TypeError("Task operation must be callable")
        if self.max_retries < 0:
            raise ValueError("max_retries cannot be negative")
        if self.retry_delay < 0:
            raise ValueError("retry_delay cannot be negative")
        object.__setattr__(self, "dependencies", tuple(self.dependencies))
        object.__setattr__(self, "tags", tuple(self.tags))
        if self.name in self.dependencies:
            raise ValueError("A task cannot depend on itself")
        if len(set(self.dependencies)) != len(self.dependencies):
            raise ValueError("Task dependencies must be unique")
