from collections.abc import AsyncGenerator

from taskiq import AsyncBroker, BrokerMessage
from taskiq.acks import AckableMessage


class TrackedPublication(AsyncBroker):
    """Record one kicker's transport outcome without changing the running broker."""

    def __init__(self, broker: AsyncBroker) -> None:
        super().__init__()
        self._broker = broker
        self.middlewares = broker.middlewares
        self.formatter = broker.formatter
        self.result_backend = broker.result_backend
        self.id_generator = broker.id_generator
        self.confirmed = False

    async def kick(self, message: BrokerMessage) -> None:
        await self._broker.kick(message)
        self.confirmed = True

    def listen(self) -> AsyncGenerator[bytes | AckableMessage, None]:
        return self._broker.listen()
