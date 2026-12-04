from collections.abc import AsyncIterator

try:
    from dishka import Provider, Scope
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-rabbit-dishka] to use this provider.",
        name=error.name,
    ) from error

from .. import RabbitApp, RabbitProducer


class RabbitProducerProvider(Provider):
    """Provide one producer for the lifetime of an async Dishka container."""

    def __init__(self, rabbit: RabbitApp) -> None:
        super().__init__()
        self._rabbit = rabbit
        self.provide(self._producer, scope=Scope.APP)

    async def _producer(self) -> AsyncIterator[RabbitProducer]:
        async with self._rabbit.producer() as producer:
            yield producer
