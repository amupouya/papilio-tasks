from collections.abc import AsyncGenerator, Callable, Iterable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from ._native import KafkaBroker
from ._producer import KafkaProducer
from ._router import KafkaRouter, Subscription

BrokerFactory = Callable[[tuple[str, ...]], KafkaBroker]


def _create_broker(servers: tuple[str, ...]) -> KafkaBroker:
    return KafkaBroker(servers, acks="all")


class KafkaApp:
    """Build fresh consumer brokers and own sender lifetimes."""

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

    def include_router(self, router: KafkaRouter) -> None:
        """Snapshot a router without attaching it to a process-owned broker."""
        subscriptions = self._subscriptions.copy()
        for declaration in router.declarations:
            key = declaration.topic.name, declaration.group_id
            if key in subscriptions:
                topic, group = key
                raise ValueError(
                    f"Topic {topic!r} already has a subscriber in group {group!r}."
                )
            subscriptions[key] = declaration
        self._subscriptions = subscriptions

    def create_broker(self) -> KafkaBroker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._servers)
        for sub in self._subscriptions.values():
            if sub.ack_policy is None:
                subscriber = broker.subscriber(
                    sub.topic,
                    group_id=sub.group_id,
                    auto_offset_reset=sub.auto_offset_reset,
                    max_workers=sub.max_workers,
                )
            else:
                subscriber = broker.subscriber(
                    sub.topic,
                    group_id=sub.group_id,
                    auto_offset_reset=sub.auto_offset_reset,
                    max_workers=sub.max_workers,
                    ack_policy=sub.ack_policy,
                )
            subscriber(sub.handler)
        return broker

    def producer(self) -> AbstractAsyncContextManager[KafkaProducer]:
        """Open a publisher-only broker for reuse across sends."""
        return self._open_producer()

    @asynccontextmanager
    async def _open_producer(self) -> AsyncGenerator[KafkaProducer, None]:
        broker = self._broker_factory(self._servers)
        async with AsyncExitStack() as stack:
            stack.push_async_callback(broker.stop)
            await broker.connect()
            yield KafkaProducer(broker)
