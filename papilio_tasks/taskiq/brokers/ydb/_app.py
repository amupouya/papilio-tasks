from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from functools import partial
from types import FunctionType
from typing import Generic, TypeVar, cast

from ..._tools.registration import copy_task_function
from ._broker import YdbBroker, validate_topic
from ._producer import YdbProducer, open_producer
from ._router import Route, YdbRouter

_Broker = TypeVar("_Broker", bound=YdbBroker)


class YdbApp(Generic[_Broker]):
    """Compose module routers around native YDB topics."""

    def __init__(
        self, *, topic_path: str, broker_factory: Callable[[tuple[str, ...]], _Broker]
    ) -> None:
        self._topic_path = validate_topic(topic_path)
        self._broker_factory = broker_factory
        self._routes: dict[str, Route] = {}

    def include_router(self, router: YdbRouter) -> None:
        """Resolve task, router and app topic defaults in that order."""
        fallback = self._topic_path if router.topic_path is None else router.topic_path
        routes = self._routes.copy()
        for handler, override in router.tasks:
            name = f"{handler.__module__}:{handler.__name__}"
            if name in routes:
                raise ValueError(f"Task {name!r} is already registered.")
            topic = fallback if override is None else override
            destination = validate_topic(topic)
            routes[name] = Route(handler, name, destination)
        self._routes = routes

    def _topics(self) -> tuple[str, ...]:
        topics = dict.fromkeys(route.topic_path for route in self._routes.values())
        return tuple(topics)

    def _broker(self, topics: tuple[str, ...]) -> _Broker:
        broker = self._broker_factory(topics)
        if set(broker.topics) != set(topics):
            raise ValueError("YDB broker factory must configure the selected topics.")
        return broker

    def worker(self, *, topics: Sequence[str] | str | None = None) -> _Broker:
        """Create a worker for all registered topics or a selection."""
        available = self._topics()
        if topics is None:
            selected = available
        elif isinstance(topics, str):
            selected = (topics,)
        else:
            unique = dict.fromkeys(topics)
            selected = tuple(unique)
        destinations = set(selected)
        if not destinations or destinations.difference(available):
            raise ValueError("YDB worker requires topics with registered tasks.")

        broker = self._broker(selected)
        for route in self._routes.values():
            if route.topic_path in destinations:
                original = cast(FunctionType, route.handler)
                handler = copy_task_function(original)
                broker.register_task(
                    handler, task_name=route.name, topic_path=route.topic_path
                )
        return broker

    def producer(self) -> AbstractAsyncContextManager[YdbProducer]:
        """Open a shared broker for the sender's lifespan."""
        topics = self._topics() or (self._topic_path,)
        factory = partial(self._broker, topics)
        return open_producer(factory, self._routes)
