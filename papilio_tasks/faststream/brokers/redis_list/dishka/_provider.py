from collections.abc import AsyncIterator

try:
    from dishka import Provider, Scope
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-redis-dishka] to use these providers.",
        name=error.name,
    ) from error

from .. import RedisListApp, RedisListProducer


class RedisListProducerProvider(Provider):
    def __init__(self, app: RedisListApp) -> None:
        super().__init__()
        self._app = app
        self.provide(self._producer, scope=Scope.APP)

    async def _producer(self) -> AsyncIterator[RedisListProducer]:
        async with self._app.producer() as producer:
            yield producer
