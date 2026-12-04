from collections.abc import AsyncIterator

try:
    from dishka import Provider, Scope
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-confluent-dishka] to use this provider.",
        name=error.name,
    ) from error

from .. import KafkaApp, KafkaProducer


class KafkaProducerProvider(Provider):
    """Provide one producer for the lifetime of an async Dishka container."""

    def __init__(self, kafka: KafkaApp) -> None:
        super().__init__()
        self._kafka = kafka
        self.provide(self._producer, scope=Scope.APP)

    async def _producer(self) -> AsyncIterator[KafkaProducer]:
        async with self._kafka.producer() as producer:
            yield producer
