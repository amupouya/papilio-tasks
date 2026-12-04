from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Callable, Iterable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from typing import Generic, Protocol, TypeVar

from ._event import NativeTopic
from ._router import GroupRouter, Subscription


class Connection(Protocol):
    async def connect(self) -> object: ...

    async def stop(self) -> None: ...


Broker = TypeVar("Broker", bound=Connection)
Producer = TypeVar("Producer")


class GroupApp(ABC, Generic[NativeTopic, Broker, Producer]):
    """Assemble native Kafka subscriptions and own the publisher connection."""

    def __init__(
        self,
        bootstrap_servers: str | Iterable[str],
        broker_factory: Callable[[tuple[str, ...]], Broker],
    ) -> None:
        self._servers = (
            (bootstrap_servers,)
            if isinstance(bootstrap_servers, str)
            else tuple(bootstrap_servers)
        )
        self._broker_factory = broker_factory
        self._subscriptions: dict[tuple[str, str], Subscription[NativeTopic]] = {}

    def include_router(self, router: GroupRouter[NativeTopic]) -> None:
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

    @abstractmethod
    def _register(
        self, broker: Broker, subscription: Subscription[NativeTopic]
    ) -> None: ...

    @abstractmethod
    def _wrap(self, broker: Broker) -> Producer: ...

    def create_broker(self) -> Broker:
        """Create a native consumer broker without connecting it."""
        broker = self._broker_factory(self._servers)
        for sub in self._subscriptions.values():
            self._register(broker, sub)
        return broker

    def producer(self) -> AbstractAsyncContextManager[Producer]:
        """Open a publisher-only broker for reuse across sends."""
        return self._open_producer()

    @asynccontextmanager
    async def _open_producer(self) -> AsyncGenerator[Producer, None]:
        broker = self._broker_factory(self._servers)
        async with AsyncExitStack() as stack:
            stack.push_async_callback(broker.stop)
            await broker.connect()
            yield self._wrap(broker)
