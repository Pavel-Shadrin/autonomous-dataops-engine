from concurrent.futures import FIRST_COMPLETED, Future, wait
from time import perf_counter
from uuid import uuid4

from dataops_engine.observability.events import EventRecorder
from dataops_engine.lineage.recorder import LineageRecorder
from dataops_engine.orchestration.context import TaskContext
from dataops_engine.orchestration.dag import DAG
from dataops_engine.orchestration.state import TaskStatus
from dataops_engine.workers.pool import WorkerPool


class Scheduler:
    def __init__(self, max_workers: int = 4):
        if max_workers < 1:
            raise ValueError("max_workers must be at least 1")
        self.max_workers = max_workers

    def execute(self, dag: DAG, context: TaskContext, statuses: dict[str, TaskStatus],
                events: EventRecorder, lineage: LineageRecorder) -> dict[str, dict]:
        dag.validate()
        tasks = dag.tasks
        pending = set(tasks)
        running: dict[Future, str] = {}
        metrics: dict[str, dict] = {}
        with WorkerPool(self.max_workers) as pool:
            while pending or running:
                progress = False

                for name in list(pending):
                    task = tasks[name]
                    dependency_states = [statuses[dep] for dep in task.dependencies]
                    if any(state in (TaskStatus.FAILED, TaskStatus.BLOCKED) for state in dependency_states):
                        statuses[name] = TaskStatus.BLOCKED
                        pending.remove(name)
                        events.record("task_blocked", context.run_id, name,
                                      reason="A dependency did not succeed")
                        lineage.record(name, task.dependencies, False)
                        metrics[name] = {"attempts": 0, "duration_seconds": 0.0, "error": "Blocked by dependency"}
                        progress = True

                available_slots = self.max_workers - len(running)
                if available_slots:
                    ready = [
                        name for name in dag.topological_order()
                        if name in pending and all(statuses[dep] == TaskStatus.SUCCEEDED
                                                   for dep in tasks[name].dependencies)
                    ]
                    for name in ready[:available_slots]:
                        statuses[name] = TaskStatus.RUNNING
                        pending.remove(name)
                        events.record("task_started", context.run_id, name)
                        running[pool.submit(tasks[name], context)] = name
                        progress = True

                if running:
                    completed, _ = wait(running, return_when=FIRST_COMPLETED)
                    for future in completed:
                        name = running.pop(future)
                        outcome = future.result()
                        metrics[name] = {
                            "attempts": outcome.attempts,
                            "duration_seconds": outcome.duration_seconds,
                            "error": outcome.error,
                        }
                        if outcome.succeeded:
                            statuses[name] = TaskStatus.SUCCEEDED
                            context.publish(name, outcome.value)
                            events.record("task_succeeded", context.run_id, name,
                                          attempts=outcome.attempts,
                                          duration_seconds=outcome.duration_seconds)
                            lineage.record(name, tasks[name].dependencies, True)
                        else:
                            statuses[name] = TaskStatus.FAILED
                            events.record("task_failed", context.run_id, name,
                                          attempts=outcome.attempts, error=outcome.error)
                            lineage.record(name, tasks[name].dependencies, False)
                    progress = True

                if not progress and pending:
                    raise RuntimeError("Scheduler stalled: pending tasks cannot become ready")

        return metrics
