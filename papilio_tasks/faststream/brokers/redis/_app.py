from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from ._native import RedisBroker
from ._producer import RedisProducer
from ._router import RedisRouter, Subscription, SubscriptionKey


class RedisApp:
    """Build fresh consumer brokers and own Redis producer lifetimes."""

    def __init__(
        self,
        url: str,
        *,
        broker_factory: Callable[[str], RedisBroker] = RedisBroker,
    ) -> None:
        self._url = url
        self._broker_factory = broker_factory
        self._subscriptions: dict[SubscriptionKey, Subscription] = {}

    def include_router(self, router: RedisRouter) -> None:
        """Include a feature's subscriptions before creating a consumer broker."""
        subscriptions = self._subscriptions.copy()
        for declaration in router.declarations:
            key = declaration.key
            if key in subscriptions:
                raise ValueError(
                    f"A Redis subscriber is already registered for {declaration.destination.name!r} "
                    "with the same subscription, list or stream group."
                )
            subscriptions[key] = declaration
        self._subscriptions = subscriptions

    def create_broker(self) -> RedisBroker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._url)
        for declaration in self._subscriptions.values():
            declaration.register(broker)
        return broker

    def producer(self) -> AbstractAsyncContextManager[RedisProducer]:
        """Open a publisher-only broker for reuse across sends."""
        return self._open_producer()

    @asynccontextmanager
    async def _open_producer(self) -> AsyncGenerator[RedisProducer]:
        broker = self._broker_factory(self._url)
        async with AsyncExitStack() as stack:
            stack.push_async_callback(broker.stop)
            await broker.connect()
            yield RedisProducer(broker)
