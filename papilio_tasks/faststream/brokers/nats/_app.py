from collections.abc import AsyncGenerator, Callable, Iterable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from ._native import NatsBroker
from ._producer import NatsProducer
from ._router import NatsRouter, Subscription, SubscriptionKey


class NatsApp:
    """Build fresh consumer brokers and own NATS producer lifetimes."""

    def __init__(
        self,
        servers: str | Iterable[str],
        *,
        broker_factory: Callable[[tuple[str, ...]], NatsBroker] = NatsBroker,
    ) -> None:
        self._servers = (servers,) if isinstance(servers, str) else tuple(servers)
        self._broker_factory = broker_factory
        self._subscriptions: dict[SubscriptionKey, Subscription] = {}

    def include_router(self, router: NatsRouter) -> None:
        """Include a feature's subscriptions before creating a consumer broker."""
        subscriptions = self._subscriptions.copy()
        for declaration in router.declarations:
            key = declaration.key
            if key in subscriptions:
                raise ValueError(
                    f"A NATS subscriber is already registered for {declaration.subject!r} "
                    "with the same subscription, queue or durable consumer."
                )
            subscriptions[key] = declaration
        self._subscriptions = subscriptions

    def create_broker(self) -> NatsBroker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._servers)
        for declaration in self._subscriptions.values():
            declaration.register(broker)
        return broker

    def producer(self) -> AbstractAsyncContextManager[NatsProducer]:
        """Open a publisher-only broker for reuse across sends."""
        return self._open_producer()

    @asynccontextmanager
    async def _open_producer(self) -> AsyncGenerator[NatsProducer]:
        broker = self._broker_factory(self._servers)
        async with AsyncExitStack() as stack:
            stack.push_async_callback(broker.stop)
            await broker.connect()
            yield NatsProducer(broker)
