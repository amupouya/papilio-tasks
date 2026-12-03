from contextlib import AbstractAsyncContextManager
from functools import partial
from types import FunctionType
from typing import Generic, Protocol, TypeVar, cast

from ..._functions import copy_task_function
from ._native import ListQueueBroker, PubSubBroker, RedisStreamBroker
from ._producer import RedisProducer, open_producer
from ._router import RedisRouter, Route

_Broker = TypeVar("_Broker", bound=ListQueueBroker | PubSubBroker | RedisStreamBroker)
_Broker_co = TypeVar(
    "_Broker_co",
    bound=ListQueueBroker | PubSubBroker | RedisStreamBroker,
    covariant=True,
)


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

    def include_router(self, router: RedisRouter) -> None:
        """Resolve task, router and application defaults in that order."""
        queue = self._queue if router.queue is None else _named_queue(router.queue)
        routes = self._routes.copy()
        for handler, override in router.tasks:
            name = f"{handler.__module__}:{handler.__name__}"
            if name in routes:
                raise ValueError(f"Task {name!r} is already registered.")
            destination = queue if override is None else _named_queue(override)
            routes[name] = Route(handler, name, destination)
        self._routes = routes

    def worker(self, *, queue: str | None = None) -> _Broker:
        """Create a native worker broker for its configured destination or streams."""
        selected = self._queue if queue is None else _named_queue(queue)
        broker = self._broker_factory(queue_name=selected)
        if broker.queue_name != selected:
            raise ValueError(
                f"Redis worker factory must configure {selected!r} as its queue."
            )
        queues = {selected}
        if isinstance(broker, RedisStreamBroker):
            queues.update(broker.additional_streams)
        routes = [route for route in self._routes.values() if route.queue in queues]
        if not routes:
            raise ValueError(f"No tasks are registered for Redis worker {selected!r}.")
        for route in routes:
            original = cast(FunctionType, route.handler)
            handler = copy_task_function(original)
            broker.register_task(handler, task_name=route.name, queue_name=route.queue)
        return broker

    def producer(self) -> AbstractAsyncContextManager[RedisProducer]:
        """Start one native broker for use throughout the sending process lifespan."""
        factory = partial(self._broker_factory, queue_name=self._queue)
        return open_producer(factory, self._routes)
