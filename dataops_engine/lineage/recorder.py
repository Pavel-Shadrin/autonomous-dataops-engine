from dataclasses import asdict, dataclass
from threading import RLock


@dataclass(frozen=True)
class LineageRecord:
    task_name: str
    input_tasks: tuple[str, ...]
    output_available: bool


class LineageRecorder:
    def __init__(self):
        self._records: list[LineageRecord] = []
        self._lock = RLock()

    def record(self, task_name: str, input_tasks: tuple[str, ...], output_available: bool):
        record = LineageRecord(task_name, tuple(input_tasks), output_available)
        with self._lock:
            self._records.append(record)
        return record

    @property
    def records(self) -> list[LineageRecord]:
        with self._lock:
            return list(self._records)

    def to_dicts(self):
        return [asdict(record) for record in self.records]
