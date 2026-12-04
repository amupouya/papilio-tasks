from collections.abc import AsyncIterator

try:
    from dishka import Provider, Scope
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-mqtt-dishka] to use this provider.",
        name=error.name,
    ) from error

from .. import MQTTApp, MQTTProducer


class MQTTProducerProvider(Provider):
    """Provide one producer for the lifetime of an async Dishka container."""

    def __init__(self, mqtt: MQTTApp) -> None:
        super().__init__()
        self._mqtt = mqtt
        self.provide(self._producer, scope=Scope.APP)

    async def _producer(self) -> AsyncIterator[MQTTProducer]:
        async with self._mqtt.producer() as producer:
            yield producer
