from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager

from ..._tools.publishing import TaskProducer, publication
from ._broker import YdbBroker
from ._router import Route


class YdbProducer(TaskProducer):
    """Send module tasks through the app's active topic writers."""


@asynccontextmanager
async def open_producer(
    factory: Callable[[], YdbBroker], routes: Mapping[str, Route]
) -> AsyncGenerator[YdbProducer, None]:
    publications = {
        route.handler: publication(
            route.handler, route.name, topic_path=route.topic_path
        )
        for route in routes.values()
    }
    broker = factory()
    async with broker:
        try:
            yield YdbProducer(broker, publications)
        finally:
            publications.clear()
