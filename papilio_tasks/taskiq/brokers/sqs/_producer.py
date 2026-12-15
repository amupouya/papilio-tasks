from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager

from ..._tools.publishing import Publication, TaskProducer, publication
from ._binding import SQSBinding
from ._router import Route


class SQSProducer(TaskProducer):
    """Send module tasks through the app's active SQS broker."""


@asynccontextmanager
async def open_producer(
    factory: Callable[[], SQSBinding], routes: Mapping[str, Route]
) -> AsyncGenerator[SQSProducer, None]:
    broker = factory()
    try:
        publications: dict[Callable[..., object], Publication] = {}
        for route in routes.values():
            labels = route.labels(broker.queue_label)
            publications[route.handler] = publication(
                route.handler, route.name, **labels
            )
        producer = SQSProducer(broker, publications)
        await broker.startup()
        try:
            yield producer
        finally:
            publications.clear()
    finally:
        await broker.shutdown()
