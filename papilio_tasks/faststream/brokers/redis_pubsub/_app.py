from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager

from .._app import App
from .._connection import connected
from ._native import NativeRouter, RedisBroker
from ._producer import RedisPubSubProducer
from ._router import RedisPubSubRouter, Subscription


class RedisPubSubApp(App):
    def __init__(
        self,
        url: str,
        *,
        broker_factory: Callable[[str], RedisBroker] = RedisBroker,
    ) -> None:
        self._url = url
        self._broker_factory = broker_factory
        self._subscriptions: dict[int, Subscription] = {}
        self._consumer = self._broker_factory(url)
        super().__init__(self._consumer)

    def include_router(self, router: RedisPubSubRouter) -> None:
        """Attach a feature router before starting the application."""
        declarations = router.declarations
        subscriptions = self._subscriptions.copy()
        for declaration in declarations:
            key = id(declaration)
            if key in subscriptions:
                raise ValueError(
                    f"A Redis subscriber is already registered for {declaration.target.name!r}."
                )
            subscriptions[key] = declaration
        native_router = NativeRouter()
        for declaration in declarations:
            declaration.register(native_router)
        self._consumer.include_router(native_router)
        self._subscriptions = subscriptions

    def create_broker(self) -> RedisBroker:
        """Create a fresh native consumer broker without connecting it."""
        broker = self._broker_factory(self._url)
        for declaration in self._subscriptions.values():
            declaration.register(broker)
        return broker

    @asynccontextmanager
    async def producer(self) -> AsyncGenerator[RedisPubSubProducer]:
        """Open a sending connection for reuse across publications."""
        broker = self._broker_factory(self._url)
        async with connected(broker):
            yield RedisPubSubProducer(broker)
