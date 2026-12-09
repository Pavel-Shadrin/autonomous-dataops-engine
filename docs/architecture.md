# Architecture and design notes

## DAG model

A workflow is represented as a directed acyclic graph. An edge `A -> B` means
that task B cannot start until A succeeds. The graph validates unknown
dependencies and cycles before execution.

## Scheduler

The scheduler repeatedly:
1. marks pending tasks blocked when any dependency failed or was blocked;
2. submits tasks whose dependencies have all succeeded;
3. waits for at least one in-flight task to complete;
4. records outcomes and makes newly eligible tasks available.

This event-driven loop avoids sleeping or polling when work is in flight.
The scheduler bounds in-flight tasks by `max_workers`.

## State model

`PENDING -> RUNNING -> SUCCEEDED | FAILED`
`PENDING -> BLOCKED`

Retries occur inside the worker invocation. A task is marked running once for
the overall attempt sequence; its outcome includes the number of attempts.

## Context and lineage

The context stores outputs by task name and provides run metadata. Outputs are
published only after a task completes successfully. Lineage records list the
declared upstream dependencies and the produced task output reference.

## Concurrency model

The current worker pool uses `concurrent.futures.ThreadPoolExecutor`. This is
appropriate for I/O-bound operations and makes local concurrency easy to
inspect. It is not a distributed executor. A future process or remote executor
would need explicit serialization, transport, worker registration, and
failure-recovery contracts.
