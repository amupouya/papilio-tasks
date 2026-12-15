from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING

from ... import schedulers
from ._broker import BrokerFactory, build_broker
from ._broker import create_broker as create_rabbit_broker
from ._native import AioPikaBroker, Exchange, Queue
from ._producer import RabbitProducer, open_producer
from ._router import RabbitRouter
from ._topology import (
    Topology,
    exchange_config,
    queue_config,
    worker_routes,
)

if TYPE_CHECKING:
    from taskiq import ScheduleSource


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
        broker_factory: BrokerFactory = create_rabbit_broker,
    ) -> None:
        self._url = url
        self._exchange = exchange_config(exchange)
        self._queue = queue_config(queue)
        self._broker_factory = broker_factory
        self._topology = Topology()

    def include_router(self, router: RabbitRouter) -> None:
        """Snapshot a feature's declarations and validate their resolved topology."""
        self._topology.include(router, self._exchange, self._queue)

    def create_broker(
        self, *, exchange: str | None = None, queues: Sequence[str] | None = None
    ) -> AioPikaBroker:
        """Build a native worker broker for one exchange and its selected queues."""
        exchange_name = self._exchange.name if exchange is None else exchange
        values = self._topology.routes.values()
        routes = worker_routes(values, exchange_name, queues)
        broker, _ = build_broker(self._url, self._broker_factory, routes)
        return broker

    def create_scheduler(
        self,
        *,
        exchange: str | None = None,
        queues: Sequence[str] | None = None,
        sources: Sequence["ScheduleSource"] = (),
        labels: bool = False,
    ) -> schedulers.Scheduler:
        """Create a Taskiq scheduler for the selected destinations."""
        broker = self.create_broker(exchange=exchange, queues=queues)
        return schedulers.Scheduler(broker, sources=sources, labels=labels)

    def producer(self) -> AbstractAsyncContextManager[RabbitProducer]:
        """Open a native producer broker per configured exchange until scope exit."""
        values = self._topology.routes.values()
        snapshot = tuple(values)
        return open_producer(self._url, self._broker_factory, snapshot)
