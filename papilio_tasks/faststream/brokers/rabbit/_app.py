from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager

from .._app import App
from .._connection import connected
from ._native import Channel, NativeRouter, RabbitBroker
from ._producer import RabbitProducer
from ._router import RabbitRouter, Subscription


def _create_broker(url: str) -> RabbitBroker:
    channel = Channel(publisher_confirms=True, on_return_raises=True)
    return RabbitBroker(url, default_channel=channel)


class RabbitApp(App):
    """Run RabbitMQ feature routers and open independent producer scopes."""

    def __init__(
        self,
        url: str,
        *,
        broker_factory: Callable[[str], RabbitBroker] = _create_broker,
    ) -> None:
        self._url = url
        self._broker_factory = broker_factory
        self._subscriptions: dict[str, Subscription] = {}
        self._consumer = self._broker_factory(self._url)
        super().__init__(self._consumer)

    def include_router(self, router: RabbitRouter) -> None:
        """Attach a feature router before starting the application."""
        declarations = router.declarations
        subscriptions = self._subscriptions.copy()
        for declaration in declarations:
            name = declaration.queue.name
            if name in subscriptions:
                raise ValueError(
                    f"Queue {name!r} already has a subscriber. "
                    "Use a separate queue for another event or consumer."
                )
            subscriptions[name] = declaration
        native_router = NativeRouter()
        for declaration in declarations:
            declaration.register(native_router)
        self._consumer.include_router(native_router)
        self._subscriptions = subscriptions

    def create_broker(self) -> RabbitBroker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._url)
        for declaration in self._subscriptions.values():
            declaration.register(broker)
        return broker

    @asynccontextmanager
    async def producer(self) -> AsyncGenerator[RabbitProducer]:
        """Open a publisher-only broker for reuse across sends."""
        broker = self._broker_factory(self._url)
        async with connected(broker):
            yield RabbitProducer(broker)
