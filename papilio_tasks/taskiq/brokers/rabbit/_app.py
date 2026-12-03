from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager

from ._broker import BrokerFactory, build_broker, create_broker
from ._native import AioPikaBroker, Exchange, Queue
from ._producer import RabbitProducer, open_producer
from ._router import RabbitRouter
from ._topology import (
    Route,
    exchange_config,
    include_routes,
    queue_config,
    worker_routes,
)


class RabbitApp:
    """Compose RabbitMQ task declarations and build process-owned brokers.

    A custom factory receives the resolved exchange and queues. Return a fresh
    native broker configured for that topology and the native ``queue_name`` label.
    """

    def __init__(
        self,
        url: str,
        *,
        exchange: Exchange | str,
        queue: Queue | str,
        broker_factory: BrokerFactory = create_broker,
    ) -> None:
        self._url = url
        self._exchange = exchange_config(exchange)
        self._queue = queue_config(queue)
        self._broker_factory = broker_factory
        self._routes: dict[str, Route] = {}

    def include_router(self, router: RabbitRouter) -> None:
        """Snapshot a feature's declarations and validate their resolved topology."""
        self._routes = include_routes(self._routes, router, self._exchange, self._queue)

    def worker(
        self, *, exchange: str | None = None, queues: Sequence[str] | None = None
    ) -> AioPikaBroker:
        """Build a native worker broker for one exchange and its selected queues."""
        exchange_name = self._exchange.name if exchange is None else exchange
        routes = worker_routes(self._routes.values(), exchange_name, queues)
        broker, _ = build_broker(self._url, self._broker_factory, routes)
        return broker

    def producer(self) -> AbstractAsyncContextManager[RabbitProducer]:
        """Open a native producer broker per configured exchange until scope exit."""
        return open_producer(self._url, self._broker_factory, self._routes.values())
