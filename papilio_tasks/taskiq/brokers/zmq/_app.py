from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from types import FunctionType

from ..._tools.registration import copy_task_function
from ._broker import ZeroMQBroker
from ._producer import ZeroMQProducer, open_producer
from ._router import ZeroMQRouter


class ZeroMQApp:
    """Compose module routers on one ZeroMQ publisher and worker endpoint."""

    def __init__(
        self, *, broker_factory: Callable[[], ZeroMQBroker] = ZeroMQBroker
    ) -> None:
        self._broker_factory = broker_factory
        self._tasks: dict[str, FunctionType] = {}

    def include_router(self, router: ZeroMQRouter) -> None:
        """Register a feature's task declarations before starting a broker."""
        tasks = self._tasks.copy()
        for handler in router.tasks:
            name = f"{handler.__module__}:{handler.__name__}"
            if name in tasks:
                raise ValueError(f"Task {name!r} is already registered.")
            tasks[name] = handler
        self._tasks = tasks

    def worker(self) -> ZeroMQBroker:
        """Create a Taskiq subscriber with all registered tasks."""
        broker = self._broker_factory()
        broker.is_worker_process = True
        for name, original in self._tasks.items():
            handler = copy_task_function(original)
            broker.register_task(handler, task_name=name)
        return broker

    def producer(self) -> AbstractAsyncContextManager[ZeroMQProducer]:
        """Open one publisher for the sending application's lifespan."""
        return open_producer(self._broker_factory, self._tasks)
