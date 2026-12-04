from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, Unpack, cast, overload

from ...options import TaskOptions
from ...schedulers.triggers import Cron, Interval

_Task = TypeVar("_Task", bound=Callable[..., object])


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    queue: str
    schedule: Cron | Interval | None
    labels: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class Declaration:
    handler: Callable[..., object]
    queue: str | None
    options: TaskOptions


@dataclass(frozen=True, slots=True, eq=False)
class RedisRouter:
    """Collect a feature's task functions and default Redis destination."""

    queue: str | None = None
    _tasks: list[Declaration] = field(
        default_factory=list[Declaration], init=False, repr=False
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, str | None], ...]:
        """Return a snapshot of the feature's declarations."""
        return tuple(
            (cast(FunctionType, task.handler), task.queue) for task in self._tasks
        )

    @property
    def declarations(self) -> tuple[Declaration, ...]:
        return tuple(self._tasks)

    @overload
    def task(
        self,
        handler: _Task,
        /,
        *,
        queue: str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task: ...

    @overload
    def task(
        self, /, *, queue: str | None = None, **options: Unpack[TaskOptions]
    ) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        queue: str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with an optional queue, name, schedule and native labels."""

        def declare(function: _Task) -> _Task:
            handler = function
            if not isinstance(handler, FunctionType):
                raise TypeError("RedisRouter requires Python task functions.")
            self._tasks.append(Declaration(handler, queue, options))
            return function

        if handler is None:
            return declare
        return declare(handler)
