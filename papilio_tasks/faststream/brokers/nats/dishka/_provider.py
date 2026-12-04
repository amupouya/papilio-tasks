from collections.abc import AsyncIterator

try:
    from dishka import Provider, Scope
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-nats-dishka] to use this provider.",
        name=error.name,
    ) from error

from .. import NatsApp, NatsProducer


class NatsProducerProvider(Provider):
    """Provide one producer for the lifetime of an async Dishka container."""

    def __init__(self, nats: NatsApp) -> None:
        super().__init__()
        self._nats = nats
        self.provide(self._producer, scope=Scope.APP)

    async def _producer(self) -> AsyncIterator[NatsProducer]:
        async with self._nats.producer() as producer:
            yield producer
