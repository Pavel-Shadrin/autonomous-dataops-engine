from dataclasses import dataclass
import time
from typing import Callable, TypeVar

T = TypeVar("T")


@dataclass(frozen=True)
class RetryPolicy:
    max_retries: int = 0
    delay_seconds: float = 0.0

    def __post_init__(self):
        if self.max_retries < 0 or self.delay_seconds < 0:
            raise ValueError("Retry values cannot be negative")

    def execute(self, operation: Callable[[], T]) -> tuple[T | None, int, Exception | None]:
        attempts = 0
        while True:
            attempts += 1
            try:
                return operation(), attempts, None
            except Exception as exc:
                if attempts > self.max_retries:
                    return None, attempts, exc
                if self.delay_seconds:
                    time.sleep(self.delay_seconds)
