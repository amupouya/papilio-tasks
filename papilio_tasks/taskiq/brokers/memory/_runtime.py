from collections.abc import AsyncGenerator, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from types import FunctionType
from typing import cast

from taskiq.decor import AsyncTaskiqDecoratedTask

from ... import schedulers
from ..._tools.registration import (
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._native import InMemoryBroker, ScheduleSource, drain_tasks
from ._router import Declaration, InMemoryRouter, Route
from ._runner import InMemoryRunner
from ._scheduler import LocalScheduler


def _register_task(
    broker: InMemoryBroker,
    handler: FunctionType,
    name: str,
    labels: Mapping[str, object],
) -> AsyncTaskiqDecoratedTask[..., object]:
    # Keep Taskiq's process-pool alias out of the application module.
    local_handler = copy_task_function(handler)
    local_handler.__module__ = __name__
    try:
        return broker.register_task(local_handler, task_name=name, **labels)
    finally:
        # InMemoryBroker executes locally and never uses the alias for pickling.
        alias = local_handler.__name__
        if globals().get(alias) is local_handler:
            globals().pop(alias, None)


class InMemoryApp:
    """Compose task functions and run them on a local Taskiq broker.

    The factory must return a fresh broker for each run. Its native options
    control task execution and result retention.
    """

    def __init__(
        self, *, broker_factory: Callable[[], InMemoryBroker] = InMemoryBroker
    ) -> None:
        self._broker_factory = broker_factory
        self._tasks: dict[str, Route] = {}

    def include_tasks(self, *handlers: Callable[..., object]) -> None:
        """Register Python functions from a feature as a group.

        Raises ValueError for duplicate names and TypeError for other callables.
        """
        declarations = (Declaration(handler, {}) for handler in handlers)
        self._include(declarations)

    def include_router(self, router: InMemoryRouter) -> None:
        """Register a feature's task declarations for subsequent runs."""
        self._include(router.declarations)

    def _include(self, declarations: Iterable[Declaration]) -> None:
        tasks = self._tasks.copy()
        handlers = {route.handler for route in tasks.values()}
        for declaration in declarations:
            handler = declaration.handler
            if not isinstance(handler, FunctionType):
                raise TypeError("InMemoryApp requires Python task functions.")
            options = declaration.options
            name = registration_name(handler, options)
            if name in tasks:
                raise ValueError(f"Task {name!r} is already registered.")
            if handler in handlers:
                raise ValueError(f"Task handler for {name!r} is already registered.")
            schedule, labels = registration_options(name, options, route_labels=set())
            tasks[name] = Route(handler, schedule, labels)
            handlers.add(handler)
        self._tasks = tasks

    def _register(
        self, broker: InMemoryBroker
    ) -> dict[FunctionType, AsyncTaskiqDecoratedTask[..., object]]:
        tasks: dict[FunctionType, AsyncTaskiqDecoratedTask[..., object]] = {}
        for name, route in self._tasks.items():
            handler = cast(FunctionType, route.handler)
            tasks[handler] = _register_task(broker, handler, name, route.labels)
        inline = {
            name: route.schedule
            for name, route in self._tasks.items()
            if route.schedule is not None
        }
        if inline:
            store_inline_schedules(broker, inline)
        return tasks

    def create_broker(self) -> InMemoryBroker:
        """Build a native in-memory broker with the registered local tasks."""
        broker = self._broker_factory()
        self._register(broker)
        return broker

    def create_scheduler(
        self, *, sources: Sequence[ScheduleSource] = (), labels: bool = False
    ) -> schedulers.Scheduler:
        """Create a beat that executes the registered tasks in its own process."""
        broker = self.create_broker()
        return LocalScheduler(broker, sources=sources, labels=labels)

    @asynccontextmanager
    async def run(self) -> AsyncGenerator[InMemoryRunner, None]:
        """Run registered tasks locally and drain pending work before shutdown."""
        broker = self._broker_factory()
        try:
            tasks = self._register(broker)
            await broker.startup()
            try:
                yield InMemoryRunner(tasks)
            finally:
                tasks.clear()
                await drain_tasks(broker)
        finally:
            await broker.shutdown()
