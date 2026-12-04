from asyncio import run, sleep, timeout
from contextlib import aclosing
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from taskiq import TaskiqResult
from taskiq.receiver import Receiver

from papilio_tasks.taskiq.brokers.rabbit import (
    AioPikaBroker,
    Exchange,
    Queue,
    RabbitApp,
    RabbitRouter,
)
from papilio_tasks.taskiq.results.reader import open_results
from papilio_tasks.taskiq.results.redis import RedisAsyncResultBackend


@pytest.fixture
def services() -> tuple[str, str]:
    rabbit = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    redis = environ.get("PAPILIO_TEST_REDIS_URL")
    if rabbit is None or redis is None:
        pytest.skip(
            "Set the RabbitMQ and Redis integration URLs to test remote results."
        )
    return rabbit, redis


def test_independent_redis_reader_recovers_rabbitmq_results(
    services: tuple[str, str],
) -> None:
    url, redis_url = services
    name = f"papilio-results-{uuid4().hex}"

    def results() -> RedisAsyncResultBackend[object]:
        return RedisAsyncResultBackend(redis_url, prefix_str=name, result_ex_time=3)

    def factory(
        amqp_url: str, exchange: Exchange, queues: list[Queue]
    ) -> AioPikaBroker:
        broker = AioPikaBroker(amqp_url, exchange=exchange, task_queues=queues)
        return broker.with_result_backend(results())

    app = RabbitApp(url, exchange=name, queue=name, broker_factory=factory)
    billing = RabbitRouter()

    @billing.task
    async def invoice(value: int) -> int:
        if value < 0:
            raise ValueError("Invalid invoice")
        return value

    app.include_router(billing)

    async def verify() -> None:
        worker = app.create_broker()
        worker.is_worker_process = True
        async with timeout(15):
            async with worker:
                async with app.producer() as producer:
                    good = await producer.send(invoice, value=42)
                    bad = await producer.send(invoice, value=-1)
                receiver = Receiver(worker, max_async_tasks=4)
                async with aclosing(worker.listen()) as deliveries:
                    for _ in range(2):
                        await receiver.callback(await anext(deliveries), raise_err=True)

            async with open_results(results) as reader:
                successful = reader.task(good.task_id, return_type=int)
                result = await successful.wait_result(timeout=2)
                assert_type(result, TaskiqResult[int])
                assert result.raise_for_error().return_value == 42
                assert (await successful.get_result()).return_value == 42

                failed = reader.task(bad.task_id)
                failure = await failed.wait_result(timeout=2)
                assert failure.is_err
                with pytest.raises(ValueError, match="Invalid invoice"):
                    failure.raise_for_error()

                while await successful.is_ready():
                    await sleep(0.05)

    run(verify())
