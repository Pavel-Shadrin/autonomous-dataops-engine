from dataclasses import dataclass
from typing import Iterable, Any


@dataclass(frozen=True)
class CheckResult:
    passed: bool
    check_name: str
    message: str


def not_null(values: Iterable[Any], column_name: str = "value") -> CheckResult:
    values = list(values)
    missing = sum(value is None for value in values)
    return CheckResult(missing == 0, "not_null", f"{column_name}: {missing} null value(s)")


def unique(values: Iterable[Any], column_name: str = "value") -> CheckResult:
    values = list(values)
    try:
        duplicate_count = len(values) - len(set(values))
    except TypeError as exc:
        raise TypeError("unique() requires hashable values") from exc
    return CheckResult(duplicate_count == 0, "unique", f"{column_name}: {duplicate_count} duplicate(s)")


def row_count_between(rows: Iterable[Any], minimum: int, maximum: int) -> CheckResult:
    if minimum < 0 or maximum < minimum:
        raise ValueError("Invalid row-count bounds")
    count = sum(1 for _ in rows)
    passed = minimum <= count <= maximum
    return CheckResult(passed, "row_count_between", f"row count {count}; expected {minimum}..{maximum}")
