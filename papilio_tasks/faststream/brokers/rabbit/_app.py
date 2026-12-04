from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from ._native import Channel, RabbitBroker
from ._producer import RabbitProducer
from ._router import RabbitRouter, Subscription


def _create_broker(url: str) -> RabbitBroker:
    channel = Channel(publisher_confirms=True, on_return_raises=True)
    return RabbitBroker(url, default_channel=channel)


class RabbitApp:
    """Build fresh FastStream brokers and own sender lifetimes."""

    def __init__(
        self,
        url: str,
        *,
        broker_factory: Callable[[str], RabbitBroker] = _create_broker,
    ) -> None:
        self._url = url
        self._broker_factory = broker_factory
        self._subscriptions: dict[str, Subscription] = {}

    def include_router(self, router: RabbitRouter) -> None:
        """Snapshot a router without attaching it to a process-owned broker."""
        subscriptions = self._subscriptions.copy()
        for declaration in router.declarations:
            name = declaration.queue.name
            if name in subscriptions:
                raise ValueError(
                    f"Queue {name!r} already has a subscriber. "
                    "Use a separate queue for another event or consumer."
                )
            subscriptions[name] = declaration
        self._subscriptions = subscriptions

    def create_broker(self) -> RabbitBroker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._url)
        for declaration in self._subscriptions.values():
            if declaration.ack_policy is None:
                subscriber = broker.subscriber(
                    declaration.queue, declaration.exchange, channel=declaration.channel
                )
            else:
                subscriber = broker.subscriber(
                    declaration.queue,
                    declaration.exchange,
                    channel=declaration.channel,
                    ack_policy=declaration.ack_policy,
                )
            subscriber(declaration.handler)
        return broker

    def producer(self) -> AbstractAsyncContextManager[RabbitProducer]:
        """Open a publisher-only broker for reuse across sends."""
        return self._open_producer()

    @asynccontextmanager
    async def _open_producer(self) -> AsyncGenerator[RabbitProducer]:
        broker = self._broker_factory(self._url)
        async with AsyncExitStack() as stack:
            stack.push_async_callback(broker.stop)
            await broker.connect()
            yield RabbitProducer(broker)
