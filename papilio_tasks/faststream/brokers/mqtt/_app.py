from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager

from .._app import App
from .._connection import connected
from ._native import MQTTBroker, NativeRouter
from ._producer import MQTTProducer
from ._router import MQTTRouter, Subscription


class MQTTApp(App):
    """Run MQTT feature routers and open independent producer scopes."""

    def __init__(
        self,
        url: str,
        *,
        broker_factory: Callable[[str], MQTTBroker] = MQTTBroker,
    ) -> None:
        self._url = url
        self._broker_factory = broker_factory
        self._subscriptions: dict[str, Subscription] = {}
        self._consumer = self._broker_factory(self._url)
        super().__init__(self._consumer)

    def include_router(self, router: MQTTRouter) -> None:
        """Attach a feature router before starting the application."""
        declarations = router.declarations
        subscriptions = self._subscriptions.copy()
        for declaration in declarations:
            topic_filter = declaration.broker_filter
            if topic_filter in subscriptions:
                raise ValueError(
                    f"An MQTT subscriber is already registered for filter {topic_filter!r}."
                )
            subscriptions[topic_filter] = declaration
        native_router = NativeRouter()
        for declaration in declarations:
            declaration.register(native_router)
        self._consumer.include_router(native_router)
        self._subscriptions = subscriptions

    def create_broker(self) -> MQTTBroker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._url)
        for declaration in self._subscriptions.values():
            declaration.register(broker)
        return broker

    @asynccontextmanager
    async def producer(self) -> AsyncGenerator[MQTTProducer]:
        """Open a publisher-only broker for reuse across sends."""
        broker = self._broker_factory(self._url)
        async with connected(broker) as client:
            yield MQTTProducer(broker, client)
