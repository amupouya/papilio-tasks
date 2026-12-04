from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from typing import Generic, TypeVar

from .._app import App
from .._connection import connected
from ._native import NativeRouter, RedisBroker
from ._router import FeatureRouter, Subscription, SubscriptionKey

Router = TypeVar("Router", bound=FeatureRouter)
Producer = TypeVar("Producer")


class RedisApplication(App, Generic[Router, Producer]):
    def __init__(
        self,
        url: str,
        broker_factory: Callable[[str], RedisBroker],
        producer_type: Callable[[RedisBroker], Producer],
    ) -> None:
        self._url = url
        self._broker_factory = broker_factory
        self._producer_type = producer_type
        self._subscriptions: dict[SubscriptionKey, Subscription] = {}
        self._consumer = self._broker_factory(url)
        super().__init__(self._consumer)

    def include_router(self, router: Router) -> None:
        """Attach a feature router before starting the application."""
        declarations = router.declarations
        subscriptions = self._subscriptions.copy()
        for declaration in declarations:
            key = declaration.key if declaration.key is not None else id(declaration)
            if key in subscriptions:
                raise ValueError(
                    f"A Redis subscriber is already registered for {declaration.destination!r}."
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
    async def producer(self) -> AsyncGenerator[Producer]:
        """Open a sending connection for reuse across publications."""
        broker = self._broker_factory(self._url)
        async with connected(broker):
            yield self._producer_type(broker)
