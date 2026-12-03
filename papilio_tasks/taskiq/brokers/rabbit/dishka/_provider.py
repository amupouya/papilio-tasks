from collections.abc import AsyncGenerator

try:
    from dishka import Provider, Scope
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "The RabbitMQ producer provider requires Dishka. "
        "Install papilio-tasks[taskiq-rabbit-dishka].",
        name=error.name,
    ) from error

from .._app import RabbitApp
from .._producer import RabbitProducer


class RabbitProducerProvider(Provider):
    """Share a RabbitMQ producer for the lifetime of an async Dishka container."""

    def __init__(self, rabbit: RabbitApp) -> None:
        super().__init__()
        self._rabbit = rabbit
        self.provide(self._producer, scope=Scope.APP)

    async def _producer(self) -> AsyncGenerator[RabbitProducer, None]:
        async with self._rabbit.producer() as producer:
            yield producer
