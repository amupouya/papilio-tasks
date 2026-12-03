from collections.abc import Callable
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, overload

_Task = TypeVar("_Task", bound=Callable[..., object])


def validate_queue_name(queue: str) -> str:
    name = queue.removesuffix(".fifo")
    if (
        not name
        or len(queue) > 80
        or any(
            not char.isascii() or not (char.isalnum() or char in "-_") for char in name
        )
    ):
        raise ValueError(f"Invalid SQS queue name {queue!r}.")
    return queue


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    queue: str
    group_id: str | None

    def labels(self, queue_label: str) -> dict[str, str]:
        labels = {queue_label: self.queue}
        if self.group_id is not None:
            labels["group_id"] = self.group_id
        return labels


@dataclass(frozen=True, slots=True, eq=False)
class SQSRouter:
    """Collect module task functions and default SQS destinations."""

    queue: str | None = None
    group_id: str | None = None
    _tasks: list[tuple[FunctionType, str | None, str | None]] = field(
        default_factory=list[tuple[FunctionType, str | None, str | None]],
        init=False,
        repr=False,
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, str | None, str | None], ...]:
        """Return a snapshot of the module declarations."""
        return tuple(self._tasks)

    @overload
    def task(self, handler: _Task, /) -> _Task: ...

    @overload
    def task(
        self, /, *, queue: str | None = None, group_id: str | None = None
    ) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        queue: str | None = None,
        group_id: str | None = None,
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with optional queue and message group overrides."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("SQSRouter requires Python task functions.")
            self._tasks.append((original, queue, group_id))
            return function

        if handler is None:
            return declare
        return declare(handler)
