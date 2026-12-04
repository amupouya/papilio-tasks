from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from functools import partial
from types import FunctionType
from typing import TYPE_CHECKING, Protocol, cast

from ... import schedulers
from ..._tools.registration import (
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._broker import AioKafkaBroker
from ._native import TASK_TOPIC_LABEL
from ._producer import KafkaProducer, open_producer
from ._router import KafkaRouter, Route, validate_topic

if TYPE_CHECKING:
    from taskiq import ScheduleSource


class _BrokerFactory(Protocol):
    def __call__(
        self, *, kafka_topic: str, kafka_topics: tuple[str, ...]
    ) -> AioKafkaBroker: ...


class KafkaApp:
    """Compose module routers using Kafka topics and native broker settings."""

    def __init__(self, *, topic: str, broker_factory: _BrokerFactory) -> None:
        self._topic = validate_topic(topic)
        self._broker_factory = broker_factory
        self._routes: dict[str, Route] = {}

    def include_router(self, router: KafkaRouter) -> None:
        """Resolve task, router and application defaults in that order."""
        topic = self._topic if router.topic is None else validate_topic(router.topic)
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
            override = declaration.topic
            destination = topic if override is None else validate_topic(override)
            schedule, labels = registration_options(
                name, options, route_labels={TASK_TOPIC_LABEL}
            )
            routes[name] = Route(handler, name, destination, schedule, labels)
            handlers.add(handler)
        self._routes = routes

    def _broker(self, topics: tuple[str, ...]) -> AioKafkaBroker:
        broker = self._broker_factory(kafka_topic=topics[0], kafka_topics=topics[1:])
        if set(broker.topics) != set(topics):
            raise ValueError("Kafka broker factory must configure the selected topics.")
        return broker

    def create_broker(
        self, *, topics: Sequence[str] | str | None = None
    ) -> AioKafkaBroker:
        """Create a native worker for all registered topics or a selection."""
        available = tuple(dict.fromkeys(route.topic for route in self._routes.values()))
        if topics is None:
            selected = available
        elif isinstance(topics, str):
            selected = (topics,)
        else:
            selected = tuple(dict.fromkeys(topics))
        if not selected or set(selected).difference(available):
            raise ValueError("Kafka worker requires topics with registered tasks.")
        broker = self._broker(selected)
        routes = [route for route in self._routes.values() if route.topic in selected]
        for route in routes:
            original = cast(FunctionType, route.handler)
            handler = copy_task_function(original)
            labels = {TASK_TOPIC_LABEL: route.topic, **route.labels}
            broker.register_task(handler, task_name=route.name, **labels)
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

    def producer(self) -> AbstractAsyncContextManager[KafkaProducer]:
        """Create one Kafka producer for the sending application's lifespan."""
        topics = tuple(dict.fromkeys(route.topic for route in self._routes.values()))
        factory = partial(self._broker, topics or (self._topic,))
        return open_producer(factory, self._routes)
