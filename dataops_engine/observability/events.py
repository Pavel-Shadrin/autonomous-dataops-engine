from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from threading import RLock
from typing import Any


@dataclass(frozen=True)
class Event:
    event_type: str
    run_id: str
    task_name: str | None
    timestamp: str
    details: dict[str, Any]


class EventRecorder:
    def __init__(self):
        self._events: list[Event] = []
        self._lock = RLock()

    def record(self, event_type: str, run_id: str, task_name: str | None = None, **details):
        event = Event(
            event_type=event_type,
            run_id=run_id,
            task_name=task_name,
            timestamp=datetime.now(timezone.utc).isoformat(),
            details=details,
        )
        with self._lock:
            self._events.append(event)
        return event

    @property
    def events(self) -> list[Event]:
        with self._lock:
            return list(self._events)

    def to_dicts(self) -> list[dict]:
        return [asdict(event) for event in self.events]
