from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from types import FunctionType
from typing import TYPE_CHECKING, Generic, Protocol, TypeVar

from ... import schedulers
from ..._tools.registration import (
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._native import (
    ListQueueBroker,
    ListQueueClusterBroker,
    PubSubBroker,
    RedisStreamBroker,
    RedisStreamClusterBroker,
)
from ._producer import RedisProducer, open_producer
from ._router import RedisRouter, Route
from ._sentinel import (
    ListQueueSentinelBroker,
    PubSubSentinelBroker,
    RedisStreamSentinelBroker,
)

if TYPE_CHECKING:
    from taskiq import ScheduleSource


_RedisBroker = (
    ListQueueBroker
    | ListQueueClusterBroker
    | ListQueueSentinelBroker
    | PubSubBroker
    | PubSubSentinelBroker
    | RedisStreamBroker
    | RedisStreamClusterBroker
    | RedisStreamSentinelBroker
)
Broker = TypeVar("Broker", bound=_RedisBroker)
Broker_co = TypeVar("Broker_co", bound=_RedisBroker, covariant=True)


class BrokerFactory(Protocol[Broker_co]):
    def __call__(self, *, queue_name: str) -> Broker_co: ...


def _named_queue(queue: str) -> str:
    if not queue:
        raise ValueError("RedisApp requires a named Redis destination.")
    return queue


class RedisApplication(Generic[Broker]):
    """Compose Redis task routers on fresh, application-configured native brokers."""

    def __init__(self, *, queue: str, broker_factory: BrokerFactory[Broker]) -> None:
        self._queue = _named_queue(queue)
        self._broker_factory = broker_factory
        self._routes: dict[str, Route] = {}

    def include_router(self, router: RedisRouter) -> None:
        """Resolve task, router and application defaults in that order."""
        queue = self._queue if router.queue is None else _named_queue(router.queue)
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
            override = declaration.queue
            destination = queue if override is None else _named_queue(override)
            schedule, labels = registration_options(
                name, options, route_labels={"queue_name"}
            )
            routes[name] = Route(handler, name, destination, schedule, labels)
            handlers.add(handler)
        self._routes = routes

    def create_broker(self, *, queue: str | None = None) -> Broker:
        """Create a native worker broker for its configured destination or streams."""
        selected = self._queue if queue is None else _named_queue(queue)
        broker = self._broker_factory(queue_name=selected)
        if broker.queue_name != selected:
            raise ValueError(
                f"Redis worker factory must configure {selected!r} as its queue."
            )
        queues = self._worker_queues(broker, selected)
        routes = [route for route in self._routes.values() if route.queue in queues]
        if not routes:
            raise ValueError(f"No tasks are registered for Redis worker {selected!r}.")
        for route in routes:
            handler = route.handler
            if not isinstance(handler, FunctionType):
                raise TypeError("RedisRouter requires Python task functions.")
            broker.register_task(
                copy_task_function(handler),
                task_name=route.name,
                queue_name=route.queue,
                **route.labels,
            )
        inline = {
            route.name: route.schedule for route in routes if route.schedule is not None
        }
        if inline:
            store_inline_schedules(broker, inline)
        return broker

    def _worker_queues(self, _broker: Broker, queue: str) -> set[str]:
        return {queue}

    def create_scheduler(
        self,
        *,
        queue: str | None = None,
        sources: Sequence["ScheduleSource"] = (),
        labels: bool = False,
    ) -> schedulers.Scheduler:
        """Create a Taskiq scheduler for the selected destinations."""
        broker = self.create_broker(queue=queue)
        return schedulers.Scheduler(broker, sources=sources, labels=labels)

    def producer(self) -> AbstractAsyncContextManager[RedisProducer]:
        """Start one native broker for use throughout the sending process lifespan."""

        def factory() -> Broker:
            return self._broker_factory(queue_name=self._queue)

        return open_producer(factory, self._routes)
