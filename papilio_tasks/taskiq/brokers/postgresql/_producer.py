from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from types import FunctionType
from typing import ParamSpec, TypeVar

from taskiq.kicker import AsyncKicker

from ..._tools.publishing import TaskProducer, TaskPublisher, publication
from ._broker import NativeBroker
from ._router import Route

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


class PostgreSQLProducer(TaskPublisher):
    """Send module tasks through the app's active native channel brokers."""

    def __init__(
        self, publishers: Mapping[Callable[..., object], TaskProducer]
    ) -> None:
        self._publishers = publishers
        super().__init__(publishers)

    def kicker(
        self, handler: Callable[_Parameters, _Result], /
    ) -> AsyncKicker[_Parameters, _Result]:
        """Build a native kicker for the task's configured channel."""
        publisher = (
            self._publishers.get(handler) if isinstance(handler, FunctionType) else None
        )
        if publisher is None:
            raise ValueError(f"Task {handler!r} is not registered with this producer.")
        return publisher.kicker(handler)


@asynccontextmanager
async def open_producer(
    factory: Callable[[str], NativeBroker],
    channels: Mapping[str, Mapping[str, Route]],
) -> AsyncGenerator[PostgreSQLProducer, None]:
    publishers: dict[Callable[..., object], TaskProducer] = {}
    async with AsyncExitStack() as stack:
        # Start one at a time: schema checks and migrations can share a table,
        # and the pool startup budget must hold even for many configured channels.
        for channel, tasks in channels.items():
            broker = factory(channel)
            publications = {
                route.handler: publication(route.handler, route.name, **route.labels)
                for route in tasks.values()
            }
            publisher = TaskProducer(broker, publications)
            stack.push_async_callback(broker.shutdown)
            await broker.startup()
            unique = dict.fromkeys(publications, publisher)
            publishers.update(unique)

        try:
            yield PostgreSQLProducer(publishers)
        finally:
            publishers.clear()
