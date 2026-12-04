from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import replace
from functools import partial
from hashlib import blake2s
from types import FunctionType
from typing import TYPE_CHECKING, Generic, Protocol, TypeVar, cast

from ... import schedulers
from ..._tools.registration import (
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._brokers import NatsBroker, PullBasedJetStreamBroker, PushBasedJetStreamBroker
from ._native import ConsumerConfig
from ._producer import NatsProducer, NatsTransport, open_producer
from ._router import NatsRouter, Route, matches_subject, validate_subject

if TYPE_CHECKING:
    from taskiq import ScheduleSource


_Broker = TypeVar("_Broker", bound=NatsTransport)
_Broker_co = TypeVar("_Broker_co", bound=NatsTransport, covariant=True)


class _BrokerFactory(Protocol[_Broker_co]):
    def __call__(self, *, subject: str) -> _Broker_co: ...


def _configure_consumer(
    broker: PullBasedJetStreamBroker | PushBasedJetStreamBroker, subject: str
) -> None:
    config = broker.consumer_config or ConsumerConfig()
    if config.filter_subject not in (None, subject) or config.filter_subjects:
        raise ValueError(
            "JetStream consumer configuration must use the worker subject as its only filter."
        )
    suffix = blake2s(subject.encode(), digest_size=8).hexdigest()
    if isinstance(broker, PullBasedJetStreamBroker):
        default_name = (
            f"taskiq_{suffix}" if broker.durable == "taskiq_durable" else broker.durable
        )
    else:
        default_name = broker.queue or f"taskiq_{suffix}"
    name = config.durable_name or config.name or default_name
    if (
        isinstance(broker, PushBasedJetStreamBroker)
        and broker.queue
        and name != broker.queue
    ):
        raise ValueError(
            "A JetStream push queue must match the consumer's durable name."
        )
    broker.consumer_config = replace(
        config, name=name, durable_name=name, filter_subject=subject
    )


class NatsApp(Generic[_Broker]):
    """Compose module routers using NATS subjects and native broker settings."""

    def __init__(
        self, *, subject: str, broker_factory: _BrokerFactory[_Broker]
    ) -> None:
        self._subject = validate_subject(subject)
        self._broker_factory = broker_factory
        self._routes: dict[str, Route] = {}

    def include_router(self, router: NatsRouter) -> None:
        """Resolve task, router and application defaults in that order."""
        subject = (
            self._subject
            if router.subject is None
            else validate_subject(router.subject)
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
            override = declaration.subject
            destination = subject if override is None else validate_subject(override)
            schedule, labels = registration_options(
                name, options, route_labels={"nats_subject"}
            )
            routes[name] = Route(handler, name, destination, schedule, labels)
            handlers.add(handler)
        self._routes = routes

    def _broker(self, subject: str, routes: Mapping[str, Route]) -> _Broker:
        broker = self._broker_factory(subject=subject)
        if broker.subject != subject:
            raise ValueError(
                f"NATS broker factory must configure {subject!r} as its subject."
            )
        if not isinstance(broker, NatsBroker):
            destinations = {route.subject for route in routes.values()}
            patterns = broker.stream_config.subjects
            if patterns and any(
                not any(matches_subject(pattern, name) for pattern in patterns)
                for name in destinations
            ):
                raise ValueError(
                    "JetStream stream subjects must cover the app's task destinations."
                )
            broker.stream_config = replace(
                broker.stream_config,
                subjects=list(patterns or sorted(destinations) or [subject]),
            )
        return broker

    def create_broker(self, *, subject: str | None = None) -> _Broker:
        """Create a native worker for an exact subject or wildcard subscription."""
        selected = (
            self._subject
            if subject is None
            else validate_subject(subject, subscription=True)
        )
        routes = [
            route
            for route in self._routes.values()
            if matches_subject(selected, route.subject)
        ]
        if not routes:
            raise ValueError(f"No tasks are registered for NATS worker {selected!r}.")
        broker = self._broker(selected, self._routes)
        if not isinstance(broker, NatsBroker):
            _configure_consumer(broker, selected)
        for route in routes:
            original = cast(FunctionType, route.handler)
            handler = copy_task_function(original)
            broker.register_task(
                handler,
                task_name=route.name,
                nats_subject=route.subject,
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
        subject: str | None = None,
        sources: Sequence["ScheduleSource"] = (),
        labels: bool = False,
    ) -> schedulers.Scheduler:
        """Create a Taskiq scheduler for the selected destinations."""
        broker = self.create_broker(subject=subject)
        return schedulers.Scheduler(broker, sources=sources, labels=labels)

    def producer(self) -> AbstractAsyncContextManager[NatsProducer]:
        """Create one publisher connection for the sending application's lifespan."""
        factory = partial(self._broker, self._subject, self._routes)
        return open_producer(factory, self._routes)
