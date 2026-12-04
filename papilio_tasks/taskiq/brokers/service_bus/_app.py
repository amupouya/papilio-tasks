from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from functools import partial
from types import FunctionType
from typing import Generic, TypeVar, cast

from ..._tools.registration import copy_task_function
from ._broker import ServiceBusBroker
from ._entities import Destination, Queue, Source, Topic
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
        for handler, override in router.tasks:
            name = f"{handler.__module__}:{handler.__name__}"
            if name in routes:
                raise ValueError(f"Task {name!r} is already registered.")
            destination = fallback if override is None else override
            routes[name] = Route(handler, name, destination)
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

    def worker(self, source: Source | None = None) -> _Broker:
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
        for route in routes:
            original = cast(FunctionType, route.handler)
            handler = copy_task_function(original)
            broker.register_task(
                handler, task_name=route.name, entity_name=destination.name
            )
        return broker

    def producer(self) -> AbstractAsyncContextManager[ServiceBusProducer]:
        """Open a shared broker for the sender's lifespan."""
        unique = dict.fromkeys(route.destination for route in self._routes.values())
        destinations = tuple(unique) or (self._destination,)
        factory = partial(self._broker, destinations, None)
        return open_producer(factory, self._routes)
