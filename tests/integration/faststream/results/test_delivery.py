from asyncio import Event, run, timeout
from datetime import timedelta
from uuid import uuid4

import pytest
from papilio_redis import Client

from papilio_tasks.faststream.brokers.nats import (
    AckPolicy,
    ConsumerConfig,
    JStream,
    NatsApp,
    NatsEvent,
    NatsRouter,
)
from papilio_tasks.faststream.results import (
    Progress,
    ProgressTracker,
    ResultMiddleware,
    ResultReader,
)
from papilio_tasks.faststream.results.redis import RedisResultBackend


def test_progress_is_visible_before_the_jetstream_result(
    nats_url: str, redis_url: str
) -> None:
    name = f"result_{uuid4().hex}"
    stream = JStream(name, subjects=[name])
    event = NatsEvent(int, name=name, subject=name, stream=stream)
    router = NatsRouter()
    started = Event()
    resume = Event()

    @router.subscriber(event, durable=name, pull_sub=True)
    async def process(number: int, progress: ProgressTracker) -> int:
        await progress.set_progress("working", meta={"number": number})
        started.set()
        await resume.wait()
        return number * 2

    async def verify() -> None:
        async with Client.from_url(redis_url) as client:
            backend = RedisResultBackend(client, ttl=timedelta(minutes=1))
            reader = ResultReader(backend)
            app = NatsApp(nats_url)
            app.include_router(router)
            middleware = ResultMiddleware(backend)
            app.add_middleware(middleware)
            async with timeout(12), app, app.producer() as producer:
                message = await producer.send(event, 7)
                await started.wait()
                assert await reader.get_result(message.id) is None
                assert await reader.get_progress(message.id) == Progress(
                    "working", {"number": 7}
                )
                resume.set()
                result = await reader.wait_result(message.id, timeout=5)
                assert result.value == 14
                assert result.error is None
                assert result.execution_time >= 0
                ids = [message.id, "absent", message.id]
                assert await reader.get_results(ids) == [result, None, result]
            assert await reader.get_result(message.id) == result

    run(verify())


@pytest.mark.parametrize("succeeds", [True, False])
def test_jetstream_retry_has_no_premature_result(
    nats_url: str, redis_url: str, succeeds: bool
) -> None:
    name = f"retry_{uuid4().hex}"
    stream = JStream(name, subjects=[name])
    event = NatsEvent(str, name=name, subject=name, stream=stream)
    router = NatsRouter(ack_policy=AckPolicy.NACK_ON_ERROR)
    config = ConsumerConfig(max_deliver=2)
    retried = Event()
    finish = Event()
    attempts = 0

    @router.subscriber(event, durable=name, config=config, pull_sub=True)
    async def process(value: str) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise TimeoutError("temporary")
        retried.set()
        await finish.wait()
        if not succeeds:
            raise ValueError("private data")
        return value

    async def verify() -> None:
        async with Client.from_url(redis_url) as client:
            backend = RedisResultBackend(client, ttl=timedelta(minutes=1))
            reader = ResultReader(backend)
            app = NatsApp(nats_url)
            app.include_router(router)
            middleware = ResultMiddleware(backend)
            app.add_middleware(middleware)
            async with timeout(12), app, app.producer() as producer:
                message = await producer.send(event, "done")
                await retried.wait()
                assert await reader.get_result(message.id) is None
                finish.set()
                result = await reader.wait_result(message.id, timeout=5)
                assert attempts == 2
                if succeeds:
                    assert result.value == "done"
                    assert result.error is None
                else:
                    assert result.value is None
                    assert result.error == "ValueError"

    run(verify())
