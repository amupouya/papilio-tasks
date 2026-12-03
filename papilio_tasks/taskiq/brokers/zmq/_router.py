from collections.abc import Callable
from types import FunctionType
from typing import TypeVar

_Task = TypeVar("_Task", bound=Callable[..., object])


class ZeroMQRouter:
    """Collect a feature's task functions for a ZeroMQ application."""

    def __init__(self) -> None:
        self._tasks: list[FunctionType] = []

    @property
    def tasks(self) -> tuple[FunctionType, ...]:
        """Return a snapshot of the feature's declarations."""
        return tuple(self._tasks)

    def task(self, handler: _Task, /) -> _Task:
        """Declare a task while preserving its original signature."""
        original = handler
        if not isinstance(original, FunctionType):
            raise TypeError("ZeroMQRouter requires Python task functions.")
        self._tasks.append(original)
        return handler
