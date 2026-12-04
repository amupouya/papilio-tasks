from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from functools import partial
from types import FunctionType
from typing import Generic, TypeVar, cast

from ... import schedulers
from ..._tools.registration import (
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._broker import ENTITY_LABEL, ServiceBusBroker
from ._entities import Destination, Queue, Source, Topic
from ._native import ScheduleSource
from ._producer import ServiceBusProducer, open_producer
from ._router import Route, ServiceBusRouter

_Broker = TypeVar("_Broker", bound=ServiceBusBroker)


class ServiceBusApp(Generic[_Broker]):
    """Compose module routers around Azure Service Bus queues and topics."""

    def __init__(
        self,
        *,
        destination: Destination,
        broker_factory: Callable[[tuple[Destination, ...], Source | None], _Broker],
    ) -> None:
        self._destination = destination
        self._broker_factory = broker_factory
        self._routes: dict[str, Route] = {}

    def include_router(self, router: ServiceBusRouter) -> None:
        """Resolve task, router and app destinations in that order."""
        fallback = (
            self._destination if router.destination is None else router.destination
        )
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
            override = declaration.destination
            destination = fallback if override is None else override
            schedule, labels = registration_options(
                name,
                options,
                route_labels={ENTITY_LABEL, "__task_id", "__task_name"},
            )
            labels[ENTITY_LABEL] = destination.name
            routes[name] = Route(handler, name, destination, schedule, labels)
            handlers.add(handler)
        self._routes = routes

    def _broker(
        self, destinations: tuple[Destination, ...], source: Source | None
    ) -> _Broker:
        broker = self._broker_factory(destinations, source)
        if set(broker.destinations) != set(destinations) or broker.source != source:
            raise ValueError(
                "Service Bus broker factory must use the selected topology."
            )
        return broker

    def _destinations(self) -> tuple[Destination, ...]:
        unique = dict.fromkeys(route.destination for route in self._routes.values())
        return tuple(unique) or (self._destination,)

    def _register(self, broker: _Broker, routes: Sequence[Route]) -> None:
        for route in routes:
            original = cast(FunctionType, route.handler)
            handler = copy_task_function(original)
            broker.register_task(handler, task_name=route.name, **route.labels)
        inline = {
            route.name: route.schedule for route in routes if route.schedule is not None
        }
        if inline:
            store_inline_schedules(broker, inline)

    def create_broker(self, source: Source | None = None) -> _Broker:
        """Create a worker for one queue or topic subscription."""
        if source is None:
            if not isinstance(self._destination, Queue):
                raise ValueError("A Service Bus topic worker requires a subscription.")
            source = self._destination

        destination = source if isinstance(source, Queue) else Topic(source.topic)
        routes = [
            route for route in self._routes.values() if route.destination == destination
        ]
        if not routes:
            raise ValueError(f"Service Bus source {source!r} has no registered tasks.")

        broker = self._broker((destination,), source)
        self._register(broker, routes)
        return broker

    def create_scheduler(
        self, *, sources: Sequence[ScheduleSource] = (), labels: bool = False
    ) -> schedulers.Scheduler:
        """Create a beat publisher for all included queues and topics."""
        broker = self._broker(self._destinations(), None)
        routes = tuple(self._routes.values())
        self._register(broker, routes)
        return schedulers.Scheduler(broker, sources=sources, labels=labels)

    def producer(self) -> AbstractAsyncContextManager[ServiceBusProducer]:
        """Open a shared broker for the sender's lifespan."""
        destinations = self._destinations()
        factory = partial(self._broker, destinations, None)
        return open_producer(factory, self._routes)
