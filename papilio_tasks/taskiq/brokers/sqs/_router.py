from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, Unpack, cast, overload

from ...options import TaskOptions
from ...schedulers.triggers import Cron, Interval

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
    schedule: Cron | Interval | None
    task_labels: Mapping[str, object]

    def labels(self, queue_label: str) -> dict[str, object]:
        labels = {**self.task_labels, queue_label: self.queue}
        if self.group_id is not None:
            labels["group_id"] = self.group_id
        return labels


@dataclass(frozen=True, slots=True)
class Declaration:
    handler: Callable[..., object]
    queue: str | None
    group_id: str | None
    options: TaskOptions


@dataclass(frozen=True, slots=True, eq=False)
class SQSRouter:
    """Collect module task functions and default SQS destinations."""

    queue: str | None = None
    group_id: str | None = None
    _tasks: list[Declaration] = field(
        default_factory=list[Declaration],
        init=False,
        repr=False,
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, str | None, str | None], ...]:
        """Return a snapshot of the module declarations."""
        return tuple(
            (cast(FunctionType, task.handler), task.queue, task.group_id)
            for task in self._tasks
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
        group_id: str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task: ...

    @overload
    def task(
        self,
        /,
        *,
        queue: str | None = None,
        group_id: str | None = None,
        **options: Unpack[TaskOptions],
    ) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        queue: str | None = None,
        group_id: str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with common options and optional SQS routing overrides."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("SQSRouter requires Python task functions.")
            declaration = Declaration(original, queue, group_id, options)
            self._tasks.append(declaration)
            return function

        if handler is None:
            return declare
        return declare(handler)
