from collections.abc import AsyncIterator

try:
    from dishka import Provider, Scope
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-redis-dishka] to use this provider.",
        name=error.name,
    ) from error

from .. import RedisApp, RedisProducer


class RedisProducerProvider(Provider):
    """Provide one producer for the lifetime of an async Dishka container."""

    def __init__(self, redis: RedisApp) -> None:
        super().__init__()
        self._redis = redis
        self.provide(self._producer, scope=Scope.APP)

    async def _producer(self) -> AsyncIterator[RedisProducer]:
        async with self._redis.producer() as producer:
            yield producer
