from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TypeVar, overload

from ._native import Exchange, Queue

_Task = TypeVar("_Task", bound=Callable[..., object])
_Declaration = tuple[Callable[..., object], Queue | str | None]


@dataclass(frozen=True, slots=True, eq=False)
class RabbitRouter:
    """Collect a feature's task functions and RabbitMQ destination defaults."""

    queue: Queue | str | None = None
    exchange: Exchange | str | None = None
    _tasks: list[_Declaration] = field(
        init=False, default_factory=list[_Declaration], repr=False
    )

    @property
    def tasks(self) -> tuple[_Declaration, ...]:
        """Return a snapshot of the task declarations in registration order."""
        return tuple(self._tasks)

    @overload
    def task(self, handler: _Task, /) -> _Task: ...

    @overload
    def task(
        self, /, *, queue: Queue | str | None = None
    ) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        queue: Queue | str | None = None,
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task and optionally choose its queue on the router's exchange."""

        def declare(function: _Task) -> _Task:
            self._tasks.append((function, queue))
            return function

        if handler is None:
            return declare
        return declare(handler)
