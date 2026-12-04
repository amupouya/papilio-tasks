from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from types import FunctionType
from typing import TYPE_CHECKING, Protocol

from ... import schedulers
from ..._tools.registration import (
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._native import RedisStreamBroker, RedisStreamClusterBroker
from ._producer import RedisStreamProducer, open_producer
from ._router import RedisStreamRouter, Route
from ._sentinel import RedisStreamSentinelBroker

if TYPE_CHECKING:
    from taskiq import ScheduleSource

NativeBroker = RedisStreamBroker | RedisStreamClusterBroker | RedisStreamSentinelBroker


class BrokerFactory(Protocol):
    def __call__(self, *, queue_name: str) -> NativeBroker: ...


def _named_queue(queue: str) -> str:
    if not queue:
        raise ValueError("RedisStreamApp requires a named Redis destination.")
    return queue


class RedisStreamApp:
    """Compose Taskiq workers for this Redis transport."""

    def __init__(
        self,
        url: str | None = None,
        *,
        queue: str,
        consumer_id: str = "0",
        broker_factory: BrokerFactory | None = None,
    ) -> None:
        factory = broker_factory
        if factory is None:
            if url is None:
                raise ValueError("Provide a Redis URL or a stream broker factory.")
            factory = _stream_factory(url, consumer_id)
        self._queue = _named_queue(queue)
        self._broker_factory = factory
        self._routes: dict[str, Route] = {}

    def include_router(self, router: RedisStreamRouter) -> None:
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

    def create_broker(self, *, queue: str | None = None) -> NativeBroker:
        """Create a native worker broker for its configured destination or streams."""
        selected = self._queue if queue is None else _named_queue(queue)
        broker = self._broker_factory(queue_name=selected)
        if broker.queue_name != selected:
            raise ValueError(
                f"Redis worker factory must configure {selected!r} as its queue."
            )
        queues = _worker_streams(broker, selected)
        routes = [route for route in self._routes.values() if route.queue in queues]
        if not routes:
            raise ValueError(f"No tasks are registered for Redis worker {selected!r}.")
        for route in routes:
            handler = route.handler
            if not isinstance(handler, FunctionType):
                raise TypeError("RedisStreamRouter requires Python task functions.")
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

    def producer(self) -> AbstractAsyncContextManager[RedisStreamProducer]:
        """Start one native broker for use throughout the sending process lifespan."""

        def factory() -> NativeBroker:
            return self._broker_factory(queue_name=self._queue)

        return open_producer(factory, self._routes)


def _worker_streams(broker: NativeBroker, queue: str) -> set[str]:
    queues = {queue, *broker.additional_streams}
    if isinstance(broker, RedisStreamClusterBroker):
        slots = {broker.redis.keyslot(name) for name in queues}
        if len(slots) > 1:
            raise ValueError("Redis Cluster worker streams must share a hash slot.")
    return queues


def _stream_factory(url: str, consumer_id: str) -> BrokerFactory:
    def create(*, queue_name: str) -> RedisStreamBroker:
        return RedisStreamBroker(url, queue_name=queue_name, consumer_id=consumer_id)

    return create
