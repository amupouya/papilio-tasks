from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from ._native import MQTTBroker
from ._producer import MQTTProducer
from ._router import MQTTRouter, Subscription


class MQTTApp:
    """Build fresh consumer brokers and own MQTT producer lifetimes."""

    def __init__(
        self,
        url: str,
        *,
        broker_factory: Callable[[str], MQTTBroker] = MQTTBroker,
    ) -> None:
        self._url = url
        self._broker_factory = broker_factory
        self._subscriptions: dict[str, Subscription] = {}

    def include_router(self, router: MQTTRouter) -> None:
        """Include a feature's subscriptions before creating a consumer broker."""
        subscriptions = self._subscriptions.copy()
        for declaration in router.declarations:
            topic_filter = declaration.broker_filter
            if topic_filter in subscriptions:
                raise ValueError(
                    f"An MQTT subscriber is already registered for filter {topic_filter!r}."
                )
            subscriptions[topic_filter] = declaration
        self._subscriptions = subscriptions

    def create_broker(self) -> MQTTBroker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._url)
        for declaration in self._subscriptions.values():
            declaration.register(broker)
        return broker

    def producer(self) -> AbstractAsyncContextManager[MQTTProducer]:
        """Open a publisher-only broker for reuse across sends."""
        return self._open_producer()

    @asynccontextmanager
    async def _open_producer(self) -> AsyncGenerator[MQTTProducer]:
        broker = self._broker_factory(self._url)
        async with AsyncExitStack() as stack:
            stack.push_async_callback(broker.stop)
            client = await broker.connect()
            yield MQTTProducer(broker, client)
