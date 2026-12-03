from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from functools import update_wrapper
from types import FunctionType

from taskiq.decor import AsyncTaskiqDecoratedTask

from ._native import InMemoryBroker
from ._runner import InMemoryRunner


def _register_task(
    broker: InMemoryBroker, handler: FunctionType, name: str
) -> AsyncTaskiqDecoratedTask[..., object]:
    # Keep Taskiq's process-pool alias out of the application module.
    local_handler = FunctionType(
        handler.__code__,
        handler.__globals__,
        handler.__name__,
        handler.__defaults__,
        handler.__closure__,
    )
    update_wrapper(local_handler, handler)
    local_handler.__kwdefaults__ = handler.__kwdefaults__
    local_handler.__module__ = __name__
    try:
        return broker.register_task(local_handler, task_name=name)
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
        self._tasks: dict[str, FunctionType] = {}

    def include_tasks(self, *handlers: Callable[..., object]) -> None:
        """Register Python functions from a feature as a group.

        Raises ValueError for duplicate names and TypeError for other callables.
        """
        tasks = self._tasks.copy()
        for handler in handlers:
            if not isinstance(handler, FunctionType):
                raise TypeError("InMemoryApp requires Python task functions.")
            name = f"{handler.__module__}:{handler.__name__}"
            if name in tasks:
                raise ValueError(f"Task {name!r} is already registered.")
            tasks[name] = handler
        self._tasks = tasks

    @asynccontextmanager
    async def run(self) -> AsyncGenerator[InMemoryRunner, None]:
        """Run registered tasks locally and drain pending work before shutdown."""
        broker = self._broker_factory()
        try:
            tasks: dict[FunctionType, AsyncTaskiqDecoratedTask[..., object]] = {}
            for name, handler in self._tasks.items():
                task = _register_task(broker, handler, name)
                tasks[handler] = task

            await broker.startup()
            try:
                yield InMemoryRunner(tasks)
            finally:
                tasks.clear()
                await broker.wait_all()
        finally:
            await broker.shutdown()
