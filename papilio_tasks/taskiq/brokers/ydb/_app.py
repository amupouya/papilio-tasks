from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from functools import partial
from types import FunctionType
from typing import TYPE_CHECKING, Generic, TypeVar, cast

from ... import schedulers
from ..._tools.registration import (
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._broker import TOPIC_LABEL, YdbBroker, validate_topic
from ._producer import YdbProducer, open_producer
from ._router import Route, YdbRouter

if TYPE_CHECKING:
    from taskiq import ScheduleSource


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
        handlers = {route.handler for route in routes.values()}
        for declaration in router.declarations:
            handler = declaration.handler
            options = declaration.options
            name = registration_name(handler, options)
            if name in routes:
                raise ValueError(f"Task {name!r} is already registered.")
            if handler in handlers:
                raise ValueError(f"Task handler for {name!r} is already registered.")
            override = declaration.topic_path
            topic = fallback if override is None else override
            destination = validate_topic(topic)
            schedule, labels = registration_options(
                name, options, route_labels={TOPIC_LABEL}
            )
            labels[TOPIC_LABEL] = destination
            routes[name] = Route(handler, name, destination, schedule, labels)
            handlers.add(handler)
        self._routes = routes

    def _topics(self) -> tuple[str, ...]:
        topics = dict.fromkeys(route.topic_path for route in self._routes.values())
        return tuple(topics)

    def _broker(self, topics: tuple[str, ...]) -> _Broker:
        broker = self._broker_factory(topics)
        if set(broker.topics) != set(topics):
            raise ValueError("YDB broker factory must configure the selected topics.")
        return broker

    def create_broker(self, *, topics: Sequence[str] | str | None = None) -> _Broker:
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
        routes = [
            route for route in self._routes.values() if route.topic_path in destinations
        ]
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

    def create_scheduler(
        self,
        *,
        topics: Sequence[str] | str | None = None,
        sources: Sequence["ScheduleSource"] = (),
        labels: bool = False,
    ) -> schedulers.Scheduler:
        """Create a Taskiq scheduler for the selected destinations."""
        broker = self.create_broker(topics=topics)
        return schedulers.Scheduler(broker, sources=sources, labels=labels)

    def producer(self) -> AbstractAsyncContextManager[YdbProducer]:
        """Open a shared broker for the sender's lifespan."""
        topics = self._topics() or (self._topic_path,)
        factory = partial(self._broker, topics)
        return open_producer(factory, self._routes)
