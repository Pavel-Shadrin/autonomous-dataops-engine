from enum import Enum


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    BLOCKED = "blocked"


class RunStatus(str, Enum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
