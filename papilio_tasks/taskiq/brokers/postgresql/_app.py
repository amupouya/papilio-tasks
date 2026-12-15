from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from types import FunctionType
from typing import TYPE_CHECKING, Generic, TypeVar, cast

from ... import schedulers
from ..._tools.registration import (
    RouteTable,
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._broker import NativeBroker
from ._producer import PostgreSQLProducer, open_producer
from ._router import PostgreSQLRouter, Route

if TYPE_CHECKING:
    from taskiq import ScheduleSource


_Broker = TypeVar("_Broker", bound=NativeBroker)


class PostgreSQLApp(Generic[_Broker]):
    """Compose module routers around native PostgreSQL LISTEN channels."""

    def __init__(
        self, *, channel: str, broker_factory: Callable[[str], _Broker]
    ) -> None:
        self._channel = channel
        self._broker_factory = broker_factory
        self._routes = RouteTable[Route]()

    def include_router(self, router: PostgreSQLRouter) -> None:
        """Resolve task, router and app channel defaults in that order."""
        fallback = self._channel if router.channel is None else router.channel
        routes: list[Route] = []
        for declaration in router.declarations:
            handler = declaration.handler
            options = declaration.options
            name = registration_name(handler, options)
            channel = fallback if declaration.channel is None else declaration.channel
            schedule, labels = registration_options(name, options)
            route = Route(handler, name, channel, schedule, labels)
            routes.append(route)
        self._routes.include(routes)

    def _broker(self, channel: str) -> _Broker:
        broker = self._broker_factory(channel)
        if broker.channel_name != channel:
            raise ValueError("PostgreSQL broker factory must use the selected channel.")
        return broker

    def create_broker(self, *, channel: str | None = None) -> _Broker:
        """Create a worker for one native LISTEN channel."""
        selected = self._channel if channel is None else channel
        tasks = [
            route
            for route in self._routes.by_name.values()
            if route.channel == selected
        ]
        if not tasks:
            raise ValueError(
                f"PostgreSQL channel {selected!r} has no registered tasks."
            )
        broker = self._broker(selected)
        for route in tasks:
            original = cast(FunctionType, route.handler)
            handler = copy_task_function(original)
            broker.register_task(handler, task_name=route.name, **route.labels)
        inline = {
            route.name: route.schedule for route in tasks if route.schedule is not None
        }
        if inline:
            store_inline_schedules(broker, inline)
        return broker

    def create_scheduler(
        self,
        *,
        channel: str | None = None,
        sources: Sequence["ScheduleSource"] = (),
        labels: bool = False,
    ) -> schedulers.Scheduler:
        """Create a Taskiq scheduler for the selected destinations."""
        broker = self.create_broker(channel=channel)
        return schedulers.Scheduler(broker, sources=sources, labels=labels)

    def producer(self) -> AbstractAsyncContextManager[PostgreSQLProducer]:
        """Open one broker per registered channel for the sending lifespan."""
        channels: dict[str, dict[str, Route]] = {}
        for route in self._routes.by_name.values():
            channels.setdefault(route.channel, {})[route.name] = route
        return open_producer(self._broker, channels)
