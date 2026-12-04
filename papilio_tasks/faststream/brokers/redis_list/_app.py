from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager

from ..._app import App
from .._connection import connected
from ._native import NativeRouter, RedisBroker
from ._producer import RedisListProducer
from ._router import RedisListRouter


class RedisListApp(App):
    def __init__(
        self,
        url: str,
        *,
        broker_factory: Callable[[str], RedisBroker] = RedisBroker,
    ) -> None:
        self._url = url
        self._broker_factory = broker_factory
        self._subscriptions: set[str] = set()
        self._consumer = self._broker_factory(url)
        super().__init__(self._consumer)

    def include_router(self, router: RedisListRouter) -> None:
        """Attach a feature router before starting the application."""
        declarations = router.declarations
        subscriptions = self._subscriptions.copy()
        for declaration in declarations:
            key = declaration.target.name
            if key in subscriptions:
                raise ValueError(
                    f"A Redis subscriber is already registered for {declaration.target.name!r}."
                )
            subscriptions.add(key)
        native_router = NativeRouter()
        for declaration in declarations:
            declaration.register(native_router)
        self._consumer.include_router(native_router)
        self._subscriptions = subscriptions

    @asynccontextmanager
    async def producer(self) -> AsyncGenerator[RedisListProducer]:
        """Open a sending connection for reuse across publications."""
        broker = self._broker_factory(self._url)
        async with connected(broker):
            yield RedisListProducer(broker)
