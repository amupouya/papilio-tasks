from asyncio import Event, run, timeout
from datetime import timedelta
from uuid import uuid4

from papilio_redis import Client

from papilio_tasks.faststream.brokers.redis_list import (
    RedisListApp,
    RedisListEvent,
    RedisListRouter,
)
from papilio_tasks.faststream.results import (
    Progress,
    ProgressTracker,
    ResultMiddleware,
    ResultReader,
)
from papilio_tasks.faststream.results.redis import RedisResultBackend


def test_concurrent_progress_is_bound_to_each_message(redis_url: str) -> None:
    name = uuid4().hex
    event = RedisListEvent(str, name=name, list=name)
    router = RedisListRouter()
    started = Event()
    resume = Event()

    @router.subscriber(event, max_workers=2)
    async def echo(value: str, progress: ProgressTracker) -> str:
        if value == "first":
            started.set()
            await resume.wait()
        await progress.set_progress("received", value)
        return value

    async def verify() -> None:
        async with Client.from_url(redis_url) as client:
            ttl = timedelta(minutes=1)
            backend = RedisResultBackend(client, ttl=ttl)
            reader = ResultReader(backend)
            app = RedisListApp(redis_url)
            app.include_router(router)
            middleware = ResultMiddleware(backend)
            app.add_middleware(middleware)
            async with timeout(12), app, app.producer() as producer:
                first = await producer.send(event, "first")
                await started.wait()
                second = await producer.send(event, "second")
                second_result = await reader.wait_result(second.id, timeout=5)
                assert second_result.value == "second"
                assert await reader.get_progress(second.id) == Progress(
                    "received", "second"
                )
                assert await reader.get_progress(first.id) is None
                resume.set()
                first_result = await reader.wait_result(first.id, timeout=5)
                assert first_result.value == "first"
                assert await reader.get_progress(first.id) == Progress(
                    "received", "first"
                )

    run(verify())
