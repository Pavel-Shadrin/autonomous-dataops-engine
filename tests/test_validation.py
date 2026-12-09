import pytest
from dataops_engine import DAG, Task, PipelineExecutor
from dataops_engine.workers.pool import WorkerPool


def test_task_validation():
    with pytest.raises(ValueError):
        Task("", lambda _: None)
    with pytest.raises(TypeError):
        Task("x", None)
    with pytest.raises(ValueError):
        Task("x", lambda _: None, max_retries=-1)


def test_worker_pool_validation():
    with pytest.raises(ValueError):
        WorkerPool(0)


def test_executor_validates_before_running():
    ran = {"value": False}
    dag = DAG("invalid")
    dag.add_task(Task("a", lambda _: ran.update(value=True), dependencies=("missing",)))
    with pytest.raises(ValueError):
        PipelineExecutor().run(dag)
    assert ran["value"] is False
