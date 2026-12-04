from collections.abc import AsyncGenerator, Callable

from ..._native import Broker
from ...producer import Producer, open_producer
from ._native import Provider, Scope


class ProducerProvider(Provider):
    """Make one async producer available for the application lifespan."""

    def __init__(self, create_broker: Callable[[], Broker]) -> None:
        super().__init__()
        self._create_broker = create_broker
        self.provide(self._producer, scope=Scope.APP)

    async def _producer(self) -> AsyncGenerator[Producer]:
        async with open_producer(self._create_broker) as producer:
            yield producer
