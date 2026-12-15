from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, Unpack, cast, overload

from ...options import TaskOptions
from ...schedulers.triggers import Cron, Interval
from ._entities import Destination

_Task = TypeVar("_Task", bound=Callable[..., object])


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    destination: Destination
    schedule: Cron | Interval | None
    labels: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class Declaration:
    handler: Callable[..., object]
    destination: Destination | None
    options: TaskOptions


@dataclass(frozen=True, slots=True, eq=False)
class ServiceBusRouter:
    """Collect module task functions and their Service Bus destinations."""

    destination: Destination | None = None
    _tasks: list[Declaration] = field(
        default_factory=list[Declaration],
        init=False,
        repr=False,
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, Destination | None], ...]:
        """Return a snapshot of the module declarations."""
        return tuple(
            (cast(FunctionType, task.handler), task.destination) for task in self._tasks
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
        destination: Destination | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task: ...

    @overload
    def task(
        self,
        /,
        *,
        destination: Destination | None = None,
        **options: Unpack[TaskOptions],
    ) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        destination: Destination | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with an optional destination, schedule and native labels."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("ServiceBusRouter requires Python task functions.")
            declaration = Declaration(original, destination, options)
            self._tasks.append(declaration)
            return function

        if handler is None:
            return declare
        return declare(handler)
