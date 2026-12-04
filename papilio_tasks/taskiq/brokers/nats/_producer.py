from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager

from ..._tools.publishing import TaskProducer, publication
from ._brokers import NatsBroker, PullBasedJetStreamBroker, PushBasedJetStreamBroker
from ._router import Route, matches_subject

NatsTransport = NatsBroker | PullBasedJetStreamBroker | PushBasedJetStreamBroker


class NatsProducer(TaskProducer):
    """Send tasks with the module subjects resolved by a NatsApp."""


@asynccontextmanager
async def open_producer(
    factory: Callable[[], NatsTransport], routes: Mapping[str, Route]
) -> AsyncGenerator[NatsProducer, None]:
    broker = factory()
    try:
        publications = {
            route.handler: publication(
                route.handler, route.name, nats_subject=route.subject, **route.labels
            )
            for route in routes.values()
        }
        producer = NatsProducer(broker, publications)
        if isinstance(broker, NatsBroker):
            await broker.startup()
        else:
            await broker.startup_publisher()
            name = broker.stream_config.name or broker.stream_name
            stream = await broker.js.stream_info(name)
            patterns = stream.config.subjects or []
            for subject in {route.subject for route in routes.values()}:
                if not any(matches_subject(pattern, subject) for pattern in patterns):
                    raise ValueError(
                        f"JetStream stream {name!r} does not cover subject {subject!r}."
                    )
        try:
            yield producer
            if isinstance(broker, NatsBroker):
                await broker.client.flush()
        finally:
            publications.clear()
    finally:
        await broker.shutdown()
