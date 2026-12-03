from collections.abc import Callable
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, overload

from ._entities import Destination

_Task = TypeVar("_Task", bound=Callable[..., object])


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    destination: Destination


@dataclass(frozen=True, slots=True, eq=False)
class ServiceBusRouter:
    """Collect module task functions and their Service Bus destinations."""

    destination: Destination | None = None
    _tasks: list[tuple[FunctionType, Destination | None]] = field(
        default_factory=list[tuple[FunctionType, Destination | None]],
        init=False,
        repr=False,
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, Destination | None], ...]:
        """Return a snapshot of the module declarations."""
        return tuple(self._tasks)

    @overload
    def task(self, handler: _Task, /) -> _Task: ...

    @overload
    def task(
        self, /, *, destination: Destination | None = None
    ) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        destination: Destination | None = None,
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with an optional queue or topic override."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("ServiceBusRouter requires Python task functions.")
            self._tasks.append((original, destination))
            return function

        if handler is None:
            return declare
        return declare(handler)
