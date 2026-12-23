from asyncio import run, timeout
from datetime import timedelta
from uuid import uuid4

from dishka import make_async_container
from papilio_redis import Client
from papilio_redis.dishka import ClientProvider

from papilio_tasks.faststream.brokers.redis_list import (
    RedisListApp,
    RedisListEvent,
    RedisListRouter,
)
from papilio_tasks.faststream.dependencies.dishka import FromDishka, setup_dishka
from papilio_tasks.faststream.results import (
    Progress,
    ProgressTracker,
    ResultMiddleware,
    ResultReader,
)
from papilio_tasks.faststream.results.redis import RedisResultBackend


def test_result_backend_borrows_the_dishka_client(redis_url: str) -> None:
    name = uuid4().hex
    event = RedisListEvent(str, name=name, list=name)
    router = RedisListRouter()
    client = Client.from_url(redis_url)

    @router.subscriber(event)
    async def process(
        value: str, progress: ProgressTracker, db: FromDishka[Client[bytes]]
    ) -> bool:
        await progress.set_progress("processing", value)
        return db is client

    async def verify() -> None:
        provider = ClientProvider(client)
        async with make_async_container(provider) as container:
            shared = await container.get(Client[bytes])
            ttl = timedelta(minutes=1)
            backend = RedisResultBackend(shared, ttl=ttl)
            reader = ResultReader(backend)
            app = RedisListApp(redis_url)
            app.include_router(router)
            middleware = ResultMiddleware(backend)
            app.add_middleware(middleware)
            setup_dishka(container, app)
            async with timeout(12), app, app.producer() as producer:
                message = await producer.send(event, "shared")
                result = await reader.wait_result(message.id, timeout=5)
                assert result.value is True
            assert await reader.get_progress(message.id) == Progress(
                "processing", "shared"
            )

    run(verify())
