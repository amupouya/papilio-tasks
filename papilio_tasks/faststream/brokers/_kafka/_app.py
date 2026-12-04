from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Callable, Iterable
from contextlib import asynccontextmanager
from typing import Generic, TypeVar

from .._app import App
from .._connection import Connection, connected
from ._event import NativeTopic
from ._router import GroupRouter, Subscription

Broker = TypeVar("Broker", bound=Connection[object])
Producer = TypeVar("Producer")


class GroupApp(App, ABC, Generic[NativeTopic, Broker, Producer]):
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
        self._consumer = self._broker_factory(self._servers)
        super().__init__()

    def include_router(self, router: GroupRouter[NativeTopic]) -> None:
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
        self._include(declarations)
        self._subscriptions = subscriptions

    @abstractmethod
    def _include(self, declarations: tuple[Subscription[NativeTopic], ...]) -> None: ...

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

    @asynccontextmanager
    async def producer(self) -> AsyncGenerator[Producer]:
        """Open a publisher-only broker for reuse across sends."""
        broker = self._broker_factory(self._servers)
        async with connected(broker):
            yield self._wrap(broker)
