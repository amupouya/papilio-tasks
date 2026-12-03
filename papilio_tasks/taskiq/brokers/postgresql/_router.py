from collections.abc import Callable
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, overload

_Task = TypeVar("_Task", bound=Callable[..., object])


@dataclass(frozen=True, slots=True, eq=False)
class PostgreSQLRouter:
    """Collect module task functions and their PostgreSQL channels."""

    channel: str | None = None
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
    def task(self, /, *, channel: str | None = None) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        channel: str | None = None,
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with an optional channel override."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("PostgreSQLRouter requires Python task functions.")
            self._tasks.append((original, channel))
            return function

        if handler is None:
            return declare
        return declare(handler)
