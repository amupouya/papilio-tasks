from collections.abc import Callable
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, overload

_Task = TypeVar("_Task", bound=Callable[..., object])


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    queue: str


@dataclass(frozen=True, slots=True, eq=False)
class RedisRouter:
    """Collect a feature's task functions and default Redis destination."""

    queue: str | None = None
    _tasks: list[tuple[FunctionType, str | None]] = field(
        default_factory=list[tuple[FunctionType, str | None]], init=False, repr=False
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, str | None], ...]:
        """Return a snapshot of the feature's declarations."""
        return tuple(self._tasks)

    @overload
    def task(self, handler: _Task, /) -> _Task: ...

    @overload
    def task(self, /, *, queue: str | None = None) -> Callable[[_Task], _Task]: ...

    def task(
        self, handler: _Task | None = None, /, *, queue: str | None = None
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task and optionally override the router's destination."""

        def declare(function: _Task) -> _Task:
            handler = function
            if not isinstance(handler, FunctionType):
                raise TypeError("RedisRouter requires Python task functions.")
            self._tasks.append((handler, queue))
            return function

        if handler is None:
            return declare
        return declare(handler)
