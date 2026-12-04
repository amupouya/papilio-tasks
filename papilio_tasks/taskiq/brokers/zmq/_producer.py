from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager
from typing import cast

from ..._tools.publishing import TaskProducer, publication
from ._broker import ZeroMQBroker
from ._router import Route


class ZeroMQProducer(TaskProducer):
    """Publish registered module tasks through the app's open ZeroMQ socket."""

    async def wait_for_worker(self, *, timeout: float | None = 5) -> None:
        """Wait for a worker's subscription before publishing."""
        broker = cast(ZeroMQBroker, self._broker)
        await broker.wait_for_worker(timeout=timeout)


@asynccontextmanager
async def open_producer(
    factory: Callable[[], ZeroMQBroker], routes: Mapping[str, Route]
) -> AsyncGenerator[ZeroMQProducer, None]:
    publications = {
        route.handler: publication(route.handler, route.name, **route.labels)
        for route in routes.values()
    }
    broker = factory()
    broker.is_worker_process = False
    producer = ZeroMQProducer(broker, publications)
    try:
        await broker.startup()
        yield producer
    finally:
        publications.clear()
        await broker.shutdown()
