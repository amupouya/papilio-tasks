from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from types import FunctionType
from typing import cast

from ... import schedulers
from ..._tools.registration import (
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._broker import ZeroMQBroker
from ._native import ScheduleSource, TaskiqEvents, TaskiqState
from ._producer import ZeroMQProducer, open_producer
from ._router import Route, ZeroMQRouter


class ZeroMQApp:
    """Compose module routers on one ZeroMQ publisher and worker endpoint."""

    def __init__(
        self, *, broker_factory: Callable[[], ZeroMQBroker] = ZeroMQBroker
    ) -> None:
        self._broker_factory = broker_factory
        self._routes: dict[str, Route] = {}

    def include_router(self, router: ZeroMQRouter) -> None:
        """Register a feature's task declarations before starting a broker."""
        routes = self._routes.copy()
        handlers = {route.handler for route in routes.values()}
        for declaration in router.declarations:
            handler = declaration.handler
            options = declaration.options
            name = registration_name(handler, options)
            if name in routes:
                raise ValueError(f"Task {name!r} is already registered.")
            if handler in handlers:
                raise ValueError(f"Task handler for {name!r} is already registered.")
            schedule, labels = registration_options(name, options, route_labels=set())
            routes[name] = Route(handler, name, schedule, labels)
            handlers.add(handler)
        self._routes = routes

    def _registered_broker(self, *, worker: bool) -> ZeroMQBroker:
        broker = self._broker_factory()
        broker.is_worker_process = worker
        routes = self._routes.values()
        for route in routes:
            original = cast(FunctionType, route.handler)
            handler = copy_task_function(original)
            broker.register_task(handler, task_name=route.name, **route.labels)
        inline = {
            route.name: route.schedule for route in routes if route.schedule is not None
        }
        if inline:
            store_inline_schedules(broker, inline)
        return broker

    def create_broker(self) -> ZeroMQBroker:
        """Create a Taskiq subscriber with all registered tasks."""
        return self._registered_broker(worker=True)

    def create_scheduler(
        self,
        *,
        sources: Sequence[ScheduleSource] = (),
        labels: bool = False,
        subscription_timeout: float | None = 5,
    ) -> schedulers.Scheduler:
        """Create a beat publisher that waits for a connected worker at startup."""
        broker = self._registered_broker(worker=False)

        async def wait_for_subscription(_state: TaskiqState) -> None:
            await broker.wait_for_worker(timeout=subscription_timeout)

        broker.add_event_handler(TaskiqEvents.CLIENT_STARTUP, wait_for_subscription)
        return schedulers.Scheduler(broker, sources=sources, labels=labels)

    def producer(self) -> AbstractAsyncContextManager[ZeroMQProducer]:
        """Open one publisher for the sending application's lifespan."""
        return open_producer(self._broker_factory, self._routes)
