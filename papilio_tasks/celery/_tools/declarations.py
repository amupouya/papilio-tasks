from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import (
    Any,
    Concatenate,
    Generic,
    Literal,
    ParamSpec,
    TypeVar,
    Unpack,
    overload,
)

from celery import current_app
from celery.app.task import Task
from celery.local import Proxy

from ..schedules._definition import Periodic, Schedule
from .task_options import TaskOptions

Destination = TypeVar("Destination")
P = ParamSpec("P")
R = TypeVar("R")


@dataclass(frozen=True, slots=True)
class TaskDeclaration(Generic[Destination]):
    function: Callable[..., object]
    queue: Destination | None
    options: dict[str, Any]
    periodic: Periodic | None


class TaskDeclarations(Generic[Destination]):
    """Declare a feature's tasks and default destination."""

    def __init__(self, *, queue: Destination | None = None) -> None:
        self._queue = queue
        self._tasks: dict[str, TaskDeclaration[Destination]] = {}

    def _declarations(self) -> tuple[tuple[str, TaskDeclaration[Destination]], ...]:
        entries = self._tasks.items()
        return tuple(entries)

    @overload
    def task(self, function: Callable[P, R], /) -> Task[P, R]: ...

    @overload
    def task(
        self,
        /,
        *,
        bind: Literal[True],
        name: str | None = None,
        queue: Destination | None = None,
        schedule: Schedule | Periodic | None = None,
        **options: Unpack[TaskOptions],
    ) -> Callable[[Callable[Concatenate[Task[..., Any], P], R]], Task[P, R]]: ...

    @overload
    def task(
        self,
        /,
        *,
        name: str | None = None,
        queue: Destination | None = None,
        schedule: Schedule | Periodic | None = None,
        bind: Literal[False] = False,
        **options: Unpack[TaskOptions],
    ) -> Callable[[Callable[P, R]], Task[P, R]]: ...

    def task(
        self,
        function: Callable[..., object] | None = None,
        /,
        *,
        name: str | None = None,
        queue: Destination | None = None,
        schedule: Schedule | Periodic | None = None,
        bind: bool = False,
        **options: Unpack[TaskOptions],
    ) -> Task[..., object] | Callable[[Any], Task[..., object]]:
        """Declare a Celery task with optional queue and Beat configuration."""

        def declare(handler: Callable[..., object]) -> Task[..., object]:
            task_name = name or f"{handler.__module__}.{handler.__name__}"
            if task_name in self._tasks:
                raise ValueError(
                    f"Celery task {task_name!r} is already declared on this router."
                )

            destination = queue if queue is not None else self._queue
            if schedule is None or isinstance(schedule, Periodic):
                periodic = schedule
            else:
                periodic = Periodic(schedule)
            self._tasks[task_name] = TaskDeclaration(
                handler, destination, {"bind": bind, **options}, periodic
            )

            # Celery's shared_task uses the same proxy, but registers on every app.
            return Proxy(lambda: current_app.tasks[task_name])  # pyright: ignore[reportReturnType]

        return declare if function is None else declare(function)
