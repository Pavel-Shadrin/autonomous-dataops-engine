# Autonomous DataOps Engine

A Python-based pipeline execution engine that models workflows as directed acyclic
graphs (DAGs), schedules dependency-ready tasks, executes independent tasks
concurrently, tracks outcomes, and records lightweight lineage and run events.

> **Scope:** this is a local execution engine using a thread pool. It demonstrates
> dependency-aware orchestration and concurrent execution on one machine. It is
> not a multi-node distributed cluster, managed cloud service, or production
> replacement for Airflow, Dagster, or Prefect.

## Features

- DAG validation, cycle detection, and deterministic topological ordering.
- Dependency-aware scheduling with configurable worker concurrency.
- Task lifecycle states: pending, running, succeeded, failed, and blocked.
- Retry handling with configurable attempts and delay.
- Failure isolation: independent branches can finish while descendants of a
  failed task are blocked.
- Shared, thread-safe run context for upstream outputs and run metadata.
- Structured execution events and task-level timing information.
- Optional JSON run snapshots and lineage records.
- CLI and runnable end-to-end example.
- Automated tests using only the Python standard library at runtime.

## Requirements

- Python 3.10+
- No runtime third-party dependencies.
- `pytest` is optional and only needed to run the test suite with pytest.

## Quick start

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
python -m examples.demo_pipeline
```

You can also run the example through the installed CLI:

```bash
dataops demo
```

If you do not want to install the package, run the example from the repository
root with `python -m examples.demo_pipeline`.

## Run tests

```bash
python -m pytest
```

The test suite uses pytest; install the `dev` extra before running it.

## Run your own pipeline

```python
from dataops_engine import DAG, Task, PipelineExecutor

def load(_context):
    return [2, 4, 6]

def transform(context):
    values = context.result("load")
    return [value * 10 for value in values]

def summarize(context):
    values = context.result("transform")
    return {"count": len(values), "total": sum(values)}

workflow = DAG("sample")
workflow.add_task(Task("load", load))
workflow.add_task(Task("transform", transform, dependencies=("load",)))
workflow.add_task(Task("summarize", summarize, dependencies=("transform",)))

result = PipelineExecutor(max_workers=3).run(workflow)
print(result.status)
print(result.outputs["summarize"])
```

Each operation receives a `TaskContext`. Use `context.result("task_name")` to
read the output of a completed dependency. A task should not read the output
of a task that is not declared as its dependency.

## Architecture

```text
DAG
 |
 v
Scheduler -----> ready tasks -----> ThreadPool worker pool
 |                                      |
 |<------------- task outcomes <--------|
 |
 +--> task states / run events
 +--> context outputs
 +--> lineage records
 +--> optional JSON run snapshot
```

- `orchestration/`: task model, DAG, state machine, context, executor.
- `scheduler/`: dependency-aware scheduling loop.
- `workers/`: task invocation and bounded thread pool.
- `quality/`: reusable data quality checks.
- `lineage/`: input/output relationship records.
- `observability/`: structured run and task events.
- `storage/`: atomic JSON snapshot persistence.
- `recovery/`: retry policy.

## Execution semantics

1. The DAG is validated before execution.
2. Tasks with no dependencies become eligible immediately.
3. A task is submitted only after all declared dependencies succeed.
4. A failed task is retried according to its retry policy.
5. If a dependency ultimately fails, its descendants become `blocked`.
6. Independent branches continue to execute.
7. The run is `succeeded` only if every task succeeds; otherwise it is
   `failed` if at least one task failed or was blocked.

## Reliability notes and limitations

- Concurrency is within one Python process using threads. Python threads are
  useful for I/O-bound work; CPU-bound Python workloads may not scale because
  of the GIL.
- Tasks should avoid mutating shared global state. Pass data through declared
  dependency outputs instead.
- Retries can repeat side effects. Make retried operations idempotent or protect
  external writes with idempotency keys.
- JSON snapshots are intended for inspection and demos, not as a transactional
  distributed state store.
- The engine does not yet provide a persistent scheduler, distributed workers,
  authentication, secrets management, or exactly-once execution.

## Development

The project uses a `src`-independent package layout for straightforward local
execution. Keep generated data, virtual environments, caches, and credentials
out of version control. See `docs/architecture.md` for design details.
