from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import FunctionType
from typing import TypeVar, Unpack, cast, overload

from ...options import TaskOptions
from ...schedulers.triggers import Cron, Interval

_Task = TypeVar("_Task", bound=Callable[..., object])


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    schedule: Cron | Interval | None
    labels: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class Declaration:
    handler: Callable[..., object]
    options: TaskOptions


class ZeroMQRouter:
    """Collect a feature's task functions for a ZeroMQ application."""

    def __init__(self) -> None:
        self._tasks: list[Declaration] = []

    @property
    def tasks(self) -> tuple[FunctionType, ...]:
        """Return a snapshot of the feature's declarations."""
        return tuple(cast(FunctionType, task.handler) for task in self._tasks)

    @property
    def declarations(self) -> tuple[Declaration, ...]:
        return tuple(self._tasks)

    @overload
    def task(self, handler: _Task, /, **options: Unpack[TaskOptions]) -> _Task: ...

    @overload
    def task(self, /, **options: Unpack[TaskOptions]) -> Callable[[_Task], _Task]: ...

    def task(
        self, handler: _Task | None = None, /, **options: Unpack[TaskOptions]
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with an optional name, schedule and native labels."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("ZeroMQRouter requires Python task functions.")
            declaration = Declaration(original, options)
            self._tasks.append(declaration)
            return function

        if handler is None:
            return declare
        return declare(handler)
