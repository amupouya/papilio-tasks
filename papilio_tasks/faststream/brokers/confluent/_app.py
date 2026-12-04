from collections.abc import AsyncGenerator, Callable, Iterable
from contextlib import asynccontextmanager

from .._app import App
from .._connection import connected
from ._native import KafkaBroker, NativeRouter
from ._producer import KafkaProducer
from ._router import KafkaRouter, Subscription

BrokerFactory = Callable[[tuple[str, ...]], KafkaBroker]


def _create_broker(servers: tuple[str, ...]) -> KafkaBroker:
    return KafkaBroker(servers, acks="all")


class KafkaApp(App):
    """Assemble native Kafka subscriptions and own the publisher connection."""

    def __init__(
        self,
        bootstrap_servers: str | Iterable[str],
        *,
        broker_factory: BrokerFactory = _create_broker,
    ) -> None:
        self._servers = (
            (bootstrap_servers,)
            if isinstance(bootstrap_servers, str)
            else tuple(bootstrap_servers)
        )
        self._broker_factory = broker_factory
        self._subscriptions: dict[tuple[str, str], Subscription] = {}
        self._consumer = self._broker_factory(self._servers)
        super().__init__(self._consumer)

    def include_router(self, router: KafkaRouter) -> None:
        """Attach a feature router before starting the application."""
        declarations = router.declarations
        subscriptions = self._subscriptions.copy()
        for declaration in declarations:
            key = declaration.topic.name, declaration.group_id
            if key in subscriptions:
                topic, group = key
                raise ValueError(
                    f"Topic {topic!r} already has a subscriber in group {group!r}."
                )
            subscriptions[key] = declaration
        native_router = NativeRouter()
        for declaration in declarations:
            declaration.register(native_router)
        self._consumer.include_router(native_router)
        self._subscriptions = subscriptions

    def create_broker(self) -> KafkaBroker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._servers)
        for sub in self._subscriptions.values():
            sub.register(broker)
        return broker

    @asynccontextmanager
    async def producer(self) -> AsyncGenerator[KafkaProducer]:
        """Open a publisher-only broker for reuse across sends."""
        broker = self._broker_factory(self._servers)
        async with connected(broker):
            yield KafkaProducer(broker)
