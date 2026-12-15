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
    channel: str
    schedule: Cron | Interval | None
    labels: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class Declaration:
    handler: Callable[..., object]
    channel: str | None
    options: TaskOptions


@dataclass(frozen=True, slots=True, eq=False)
class PostgreSQLRouter:
    """Collect module task functions and their PostgreSQL channels."""

    channel: str | None = None
    _tasks: list[Declaration] = field(
        default_factory=list[Declaration],
        init=False,
        repr=False,
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, str | None], ...]:
        """Return a snapshot of the module declarations."""
        return tuple(
            (cast(FunctionType, task.handler), task.channel) for task in self._tasks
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
        channel: str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task: ...

    @overload
    def task(
        self, /, *, channel: str | None = None, **options: Unpack[TaskOptions]
    ) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        channel: str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with an optional channel, name, schedule and native labels."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("PostgreSQLRouter requires Python task functions.")
            declaration = Declaration(original, channel, options)
            self._tasks.append(declaration)
            return function

        if handler is None:
            return declare
        return declare(handler)
