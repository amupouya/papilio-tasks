from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager

from ..._tools.publishing import TaskProducer, publication
from ._broker import ServiceBusBroker
from ._router import Route


class ServiceBusProducer(TaskProducer):
    """Send tasks through the app's active Service Bus broker."""


@asynccontextmanager
async def open_producer(
    factory: Callable[[], ServiceBusBroker], routes: Mapping[str, Route]
) -> AsyncGenerator[ServiceBusProducer, None]:
    publications = {
        route.handler: publication(
            route.handler, route.name, entity_name=route.destination.name
        )
        for route in routes.values()
    }
    broker = factory()
    async with broker:
        try:
            yield ServiceBusProducer(broker, publications)
        finally:
            publications.clear()
