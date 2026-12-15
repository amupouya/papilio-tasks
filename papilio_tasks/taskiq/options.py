from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal, TypedDict

from .schedulers.triggers import Cron, Interval

__all__ = ["Retry", "TaskOptions"]


def _is_exception_type(value: object) -> bool:
    return isinstance(value, type) and issubclass(value, Exception)


@dataclass(frozen=True, slots=True)
class Retry:
    """Set the number of retries after the first attempt and the matching errors."""

    max_retries: int
    on: tuple[type[Exception], ...] = (Exception,)

    def __post_init__(self) -> None:
        if type(self.max_retries) is not int or self.max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer.")
        exception_flags = map(_is_exception_type, self.on)
        if not self.on or not all(exception_flags):
            raise ValueError("on must contain one or more Exception types.")
        items = tuple(self.on)
        object.__setattr__(self, "on", items)


class TaskOptions(TypedDict, total=False):
    """Common task registration options, independent of broker selection."""

    name: str
    schedule: Cron | Interval
    retry: Retry | Literal[False]
    labels: Mapping[str, object]
