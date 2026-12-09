from concurrent.futures import ThreadPoolExecutor, Future
from dataops_engine.orchestration.context import TaskContext
from dataops_engine.orchestration.task import Task
from dataops_engine.workers.worker import TaskOutcome, execute_task


class WorkerPool:
    """Bounded local thread pool for concurrent task execution."""

    def __init__(self, max_workers: int = 4):
        if max_workers < 1:
            raise ValueError("max_workers must be at least 1")
        self.max_workers = max_workers
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="dataops-worker"
        )

    def submit(self, task: Task, context: TaskContext) -> Future[TaskOutcome]:
        return self._executor.submit(execute_task, task, context)

    def shutdown(self, wait: bool = True) -> None:
        self._executor.shutdown(wait=wait)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.shutdown()
