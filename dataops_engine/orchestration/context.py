from threading import RLock
from typing import Any


class TaskContext:
    """Thread-safe access to completed task outputs and run metadata."""

    def __init__(self, run_id: str, metadata: dict[str, Any] | None = None):
        self.run_id = run_id
        self.metadata = dict(metadata or {})
        self._outputs: dict[str, Any] = {}
        self._lock = RLock()

    def publish(self, task_name: str, value: Any) -> None:
        with self._lock:
            self._outputs[task_name] = value

    def result(self, task_name: str) -> Any:
        with self._lock:
            if task_name not in self._outputs:
                raise KeyError(f"No successful output is available for task '{task_name}'")
            return self._outputs[task_name]

    @property
    def outputs(self) -> dict[str, Any]:
        with self._lock:
            return dict(self._outputs)
