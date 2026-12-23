from asyncio import run, timeout
from datetime import timedelta
from uuid import uuid4

from papilio_redis import Client

from papilio_tasks.faststream.brokers.rabbit import (
    RabbitApp,
    RabbitEvent,
    RabbitExchange,
    RabbitRetryQueue,
    RabbitRouter,
)
from papilio_tasks.faststream.results import ResultMiddleware, ResultReader
from papilio_tasks.faststream.results.redis import RedisResultBackend


def test_rabbit_retry_keeps_only_the_final_outcome(
    rabbit_url: str, redis_url: str
) -> None:
    name = uuid4().hex
    exchange = RabbitExchange(name)
    event = RabbitEvent(str, name=name, exchange=exchange, routing_key=name)
    queue = RabbitRetryQueue(
        name, retries=1, dead_letter_exchange="", dead_letter_routing_key=f"{name}.dead"
    )
    router = RabbitRouter(queue=queue)
    attempts = 0

    @router.subscriber(event)
    async def process(value: str) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise TimeoutError("temporary")
        return value

    async def verify() -> None:
        async with Client.from_url(redis_url) as client:
            ttl = timedelta(minutes=1)
            backend = RedisResultBackend(client, ttl=ttl)
            reader = ResultReader(backend)
            app = RabbitApp(rabbit_url)
            app.include_router(router)
            middleware = ResultMiddleware(backend)
            app.add_middleware(middleware)
            async with timeout(12), app, app.producer() as producer:
                message = await producer.send(event, "recovered")
                result = await reader.wait_result(message.id, timeout=5)
                assert result.value == "recovered"
                assert attempts == 2

    run(verify())
