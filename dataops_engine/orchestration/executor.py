from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4
from typing import Any

from dataops_engine.lineage.recorder import LineageRecorder
from dataops_engine.observability.events import EventRecorder
from dataops_engine.orchestration.context import TaskContext
from dataops_engine.orchestration.dag import DAG
from dataops_engine.orchestration.state import RunStatus, TaskStatus
from dataops_engine.scheduler.engine import Scheduler
from dataops_engine.storage.json_store import JsonRunStore


@dataclass
class PipelineResult:
    run_id: str
    dag_name: str
    status: RunStatus
    task_statuses: dict[str, TaskStatus]
    outputs: dict[str, Any]
    metrics: dict[str, dict]
    events: list[dict]
    lineage: list[dict]
    started_at: str
    finished_at: str

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "dag_name": self.dag_name,
            "status": self.status.value,
            "task_statuses": {key: value.value for key, value in self.task_statuses.items()},
            "outputs": self.outputs,
            "metrics": self.metrics,
            "events": self.events,
            "lineage": self.lineage,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


class PipelineExecutor:
    def __init__(self, max_workers: int = 4):
        self.scheduler = Scheduler(max_workers=max_workers)

    def run(self, dag: DAG, metadata: dict | None = None,
            snapshot_path: str | None = None) -> PipelineResult:
        dag.validate()
        run_id = str(uuid4())
        started_at = datetime.now(timezone.utc).isoformat()
        context = TaskContext(run_id, metadata)
        statuses = {name: TaskStatus.PENDING for name in dag.tasks}
        events = EventRecorder()
        lineage = LineageRecorder()
        events.record("run_started", run_id, dag_name=dag.name)
        metrics = self.scheduler.execute(dag, context, statuses, events, lineage)
        failed = any(state in (TaskStatus.FAILED, TaskStatus.BLOCKED) for state in statuses.values())
        status = RunStatus.FAILED if failed else RunStatus.SUCCEEDED
        finished_at = datetime.now(timezone.utc).isoformat()
        events.record("run_finished", run_id, status=status.value)
        result = PipelineResult(
            run_id=run_id,
            dag_name=dag.name,
            status=status,
            task_statuses=dict(statuses),
            outputs=context.outputs,
            metrics=metrics,
            events=events.to_dicts(),
            lineage=lineage.to_dicts(),
            started_at=started_at,
            finished_at=finished_at,
        )
        if snapshot_path:
            JsonRunStore().save(snapshot_path, result.to_dict())
        return result
