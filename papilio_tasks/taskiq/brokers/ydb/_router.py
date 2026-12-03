from collections.abc import Callable
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, overload

_Task = TypeVar("_Task", bound=Callable[..., object])


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    topic_path: str


@dataclass(frozen=True, slots=True, eq=False)
class YdbRouter:
    """Collect module task functions and their YDB topic paths."""

    topic_path: str | None = None
    _tasks: list[tuple[FunctionType, str | None]] = field(
        default_factory=list[tuple[FunctionType, str | None]],
        init=False,
        repr=False,
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, str | None], ...]:
        """Return a snapshot of the module declarations."""
        return tuple(self._tasks)

    @overload
    def task(self, handler: _Task, /) -> _Task: ...

    @overload
    def task(self, /, *, topic_path: str | None = None) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        topic_path: str | None = None,
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with an optional topic override."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("YdbRouter requires Python task functions.")
            self._tasks.append((original, topic_path))
            return function

        if handler is None:
            return declare
        return declare(handler)
