from dataops_engine import DAG, Task, PipelineExecutor, RunStatus, TaskStatus


def test_end_to_end_dependency_outputs():
    dag = DAG("chain")
    dag.add_task(Task("source", lambda _: [1, 2, 3]))
    dag.add_task(Task("double", lambda ctx: [x * 2 for x in ctx.result("source")],
                      dependencies=("source",)))
    result = PipelineExecutor(max_workers=2).run(dag)
    assert result.status == RunStatus.SUCCEEDED
    assert result.outputs["double"] == [2, 4, 6]
    assert all(state == TaskStatus.SUCCEEDED for state in result.task_statuses.values())


def test_failure_blocks_descendants_but_not_independent_branch():
    dag = DAG("failure-isolation")
    dag.add_task(Task("bad", lambda _: 1 / 0))
    dag.add_task(Task("dependent", lambda _: "should not run", dependencies=("bad",)))
    dag.add_task(Task("independent", lambda _: "finished"))
    result = PipelineExecutor(max_workers=2).run(dag)
    assert result.status == RunStatus.FAILED
    assert result.task_statuses["bad"] == TaskStatus.FAILED
    assert result.task_statuses["dependent"] == TaskStatus.BLOCKED
    assert result.task_statuses["independent"] == TaskStatus.SUCCEEDED
    assert "independent" in result.outputs


def test_retry_succeeds_on_second_attempt():
    calls = {"count": 0}
    def flaky(_):
        calls["count"] += 1
        if calls["count"] == 1:
            raise RuntimeError("temporary")
        return "ok"
    dag = DAG("retry")
    dag.add_task(Task("flaky", flaky, max_retries=1))
    result = PipelineExecutor().run(dag)
    assert result.status == RunStatus.SUCCEEDED
    assert result.metrics["flaky"]["attempts"] == 2


def test_retry_exhaustion_fails():
    dag = DAG("retry-fail")
    dag.add_task(Task("always_bad", lambda _: 1 / 0, max_retries=2))
    result = PipelineExecutor().run(dag)
    assert result.task_statuses["always_bad"] == TaskStatus.FAILED
    assert result.metrics["always_bad"]["attempts"] == 3


def test_empty_dag_succeeds():
    result = PipelineExecutor().run(DAG("empty"))
    assert result.status == RunStatus.SUCCEEDED
    assert result.task_statuses == {}


def test_run_has_events_and_lineage():
    dag = DAG("lineage")
    dag.add_task(Task("a", lambda _: 1))
    dag.add_task(Task("b", lambda ctx: ctx.result("a") + 1, dependencies=("a",)))
    result = PipelineExecutor().run(dag)
    assert any(event["event_type"] == "run_finished" for event in result.events)
    assert any(item["task_name"] == "b" and item["input_tasks"] == ("a",)
               for item in result.lineage)
