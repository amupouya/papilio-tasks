from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager

from taskiq import AsyncBroker

from ..._tools.publishing import TaskProducer, publication
from ._router import Route


class RedisStreamProducer(TaskProducer):
    """Send tasks with the module destinations resolved by a RedisStreamApp."""


@asynccontextmanager
async def open_producer(
    factory: Callable[[], AsyncBroker], routes: Mapping[str, Route]
) -> AsyncGenerator[RedisStreamProducer, None]:
    broker = factory()
    try:
        publications = {
            route.handler: publication(
                route.handler, route.name, queue_name=route.queue, **route.labels
            )
            for route in routes.values()
        }
        producer = RedisStreamProducer(broker, publications)
        await broker.startup()
        try:
            yield producer
        finally:
            publications.clear()
    finally:
        await broker.shutdown()
