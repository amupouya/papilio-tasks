from collections.abc import AsyncGenerator, Callable, Iterable
from contextlib import asynccontextmanager

from .._app import App
from .._connection import connected
from ._native import NativeRouter, NatsBroker
from ._producer import NatsProducer
from ._router import NatsRouter, Subscription, SubscriptionKey


class NatsApp(App):
    """Run NATS feature routers and open independent producer scopes."""

    def __init__(
        self,
        servers: str | Iterable[str],
        *,
        broker_factory: Callable[[tuple[str, ...]], NatsBroker] = NatsBroker,
    ) -> None:
        self._servers = (servers,) if isinstance(servers, str) else tuple(servers)
        self._broker_factory = broker_factory
        self._subscriptions: dict[SubscriptionKey, Subscription] = {}
        self._consumer = self._broker_factory(self._servers)
        super().__init__(self._consumer)

    def include_router(self, router: NatsRouter) -> None:
        """Attach a feature router before starting the application."""
        declarations = router.declarations
        subscriptions = self._subscriptions.copy()
        for declaration in declarations:
            key = declaration.key
            if key in subscriptions:
                raise ValueError(
                    f"A NATS subscriber is already registered for {declaration.subject!r} "
                    "with the same subscription, queue or durable consumer."
                )
            subscriptions[key] = declaration
        native_router = NativeRouter()
        for declaration in declarations:
            declaration.register(native_router)
        self._consumer.include_router(native_router)
        self._subscriptions = subscriptions

    def create_broker(self) -> NatsBroker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._servers)
        for declaration in self._subscriptions.values():
            declaration.register(broker)
        return broker

    @asynccontextmanager
    async def producer(self) -> AsyncGenerator[NatsProducer]:
        """Open a publisher-only broker for reuse across sends."""
        broker = self._broker_factory(self._servers)
        async with connected(broker):
            yield NatsProducer(broker)
