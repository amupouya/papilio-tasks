from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from functools import partial
from types import FunctionType
from typing import TYPE_CHECKING, Generic, Protocol, TypeVar, cast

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
_Broker = TypeVar("_Broker", bound=_RedisBroker)
_Broker_co = TypeVar("_Broker_co", bound=_RedisBroker, covariant=True)


class _BrokerFactory(Protocol[_Broker_co]):
    def __call__(self, *, queue_name: str) -> _Broker_co: ...


def _named_queue(queue: str) -> str:
    if not queue:
        raise ValueError("RedisApp requires a named Redis destination.")
    return queue


class RedisApp(Generic[_Broker]):
    """Compose Redis task routers on fresh, application-configured native brokers."""

    def __init__(self, *, queue: str, broker_factory: _BrokerFactory[_Broker]) -> None:
        self._queue = _named_queue(queue)
        self._broker_factory = broker_factory
        self._routes: dict[str, Route] = {}

    @staticmethod
    def streams(
        url: str, *, queue: str, consumer_id: str = "0"
    ) -> "RedisApp[RedisStreamBroker]":
        """Create an app using standalone Redis Streams."""
        factory = partial(RedisStreamBroker, url, consumer_id=consumer_id)
        return RedisApp(queue=queue, broker_factory=factory)

    @staticmethod
    def lists(url: str, *, queue: str) -> "RedisApp[ListQueueBroker]":
        """Create an app using standalone Redis Lists."""
        factory = partial(ListQueueBroker, url)
        return RedisApp(queue=queue, broker_factory=factory)

    @staticmethod
    def pubsub(url: str, *, queue: str) -> "RedisApp[PubSubBroker]":
        """Create an app using standalone Redis Pub/Sub."""
        factory = partial(PubSubBroker, url)
        return RedisApp(queue=queue, broker_factory=factory)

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

    def create_broker(self, *, queue: str | None = None) -> _Broker:
        """Create a native worker broker for its configured destination or streams."""
        selected = self._queue if queue is None else _named_queue(queue)
        broker = self._broker_factory(queue_name=selected)
        if broker.queue_name != selected:
            raise ValueError(
                f"Redis worker factory must configure {selected!r} as its queue."
            )
        queues = {selected}
        if isinstance(
            broker,
            (RedisStreamBroker, RedisStreamClusterBroker, RedisStreamSentinelBroker),
        ):
            queues.update(broker.additional_streams)
        if isinstance(broker, RedisStreamClusterBroker):
            slots = {broker.redis.keyslot(name) for name in queues}
            if len(slots) > 1:
                raise ValueError("Redis Cluster worker streams must share a hash slot.")
        routes = [route for route in self._routes.values() if route.queue in queues]
        if not routes:
            raise ValueError(f"No tasks are registered for Redis worker {selected!r}.")
        for route in routes:
            original = cast(FunctionType, route.handler)
            handler = copy_task_function(original)
            broker.register_task(
                handler, task_name=route.name, queue_name=route.queue, **route.labels
            )
        inline = {
            route.name: route.schedule for route in routes if route.schedule is not None
        }
        if inline:
            store_inline_schedules(broker, inline)
        return broker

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
        factory = partial(self._broker_factory, queue_name=self._queue)
        return open_producer(factory, self._routes)
