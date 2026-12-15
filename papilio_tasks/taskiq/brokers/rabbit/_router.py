from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TypeVar, Unpack, overload

from ...options import TaskOptions
from ._native import Exchange, Queue

_Task = TypeVar("_Task", bound=Callable[..., object])


@dataclass(frozen=True, slots=True)
class Declaration:
    handler: Callable[..., object]
    queue: Queue | str | None
    options: TaskOptions


@dataclass(frozen=True, slots=True, eq=False)
class RabbitRouter:
    """Collect a feature's task functions and RabbitMQ destination defaults."""

    queue: Queue | str | None = None
    exchange: Exchange | str | None = None
    _tasks: list[Declaration] = field(
        init=False, default_factory=list[Declaration], repr=False
    )

    @property
    def tasks(self) -> tuple[tuple[Callable[..., object], Queue | str | None], ...]:
        """Return a snapshot of the task declarations in registration order."""
        return tuple((task.handler, task.queue) for task in self._tasks)

    @property
    def declarations(self) -> tuple[Declaration, ...]:
        return tuple(self._tasks)

    @overload
    def task(
        self,
        handler: _Task,
        /,
        *,
        queue: Queue | str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task: ...

    @overload
    def task(
        self, /, *, queue: Queue | str | None = None, **options: Unpack[TaskOptions]
    ) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        queue: Queue | str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with an optional queue, name, schedule and native labels."""

        def declare(function: _Task, /) -> _Task:
            declaration = Declaration(function, queue, options)
            self._tasks.append(declaration)
            return function

        if handler is None:
            return declare
        return declare(handler)
