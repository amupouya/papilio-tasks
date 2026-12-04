from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from types import FunctionType
from typing import Generic, TypeVar

from ..._tools.registration import copy_task_function
from ._broker import NativeBroker
from ._producer import PostgreSQLProducer, open_producer
from ._router import PostgreSQLRouter

_Broker = TypeVar("_Broker", bound=NativeBroker)


class PostgreSQLApp(Generic[_Broker]):
    """Compose module routers around native PostgreSQL LISTEN channels."""

    def __init__(
        self, *, channel: str, broker_factory: Callable[[str], _Broker]
    ) -> None:
        self._channel = channel
        self._broker_factory = broker_factory
        self._channels: dict[str, dict[str, FunctionType]] = {}

    def include_router(self, router: PostgreSQLRouter) -> None:
        """Resolve task, router and app channel defaults in that order."""
        fallback = self._channel if router.channel is None else router.channel
        channels = {channel: tasks.copy() for channel, tasks in self._channels.items()}
        names = {name for tasks in channels.values() for name in tasks}
        for handler, override in router.tasks:
            name = f"{handler.__module__}:{handler.__name__}"
            if name in names:
                raise ValueError(f"Task {name!r} is already registered.")
            channel = fallback if override is None else override
            channels.setdefault(channel, {})[name] = handler
            names.add(name)
        self._channels = channels

    def _broker(self, channel: str) -> _Broker:
        broker = self._broker_factory(channel)
        if broker.channel_name != channel:
            raise ValueError("PostgreSQL broker factory must use the selected channel.")
        return broker

    def worker(self, *, channel: str | None = None) -> _Broker:
        """Create a worker for one native LISTEN channel."""
        selected = self._channel if channel is None else channel
        tasks = self._channels.get(selected)
        if not tasks:
            raise ValueError(
                f"PostgreSQL channel {selected!r} has no registered tasks."
            )
        broker = self._broker(selected)
        for name, original in tasks.items():
            handler = copy_task_function(original)
            broker.register_task(handler, task_name=name)
        return broker

    def producer(self) -> AbstractAsyncContextManager[PostgreSQLProducer]:
        """Open one broker per registered channel for the sending lifespan."""
        return open_producer(self._broker, self._channels)
