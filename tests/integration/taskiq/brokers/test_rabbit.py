from asyncio import run, timeout
from contextlib import aclosing
from os import environ
from uuid import uuid4

import pytest
from taskiq.receiver import Receiver

from papilio_tasks.taskiq.brokers.rabbit import (
    AioPikaBroker,
    Exchange,
    Queue,
    QueueType,
)


def _broker(url: str, name: str) -> AioPikaBroker:
    exchange = Exchange(name=name, auto_delete=True)
    queue = Queue(
        name=name,
        type=QueueType.CLASSIC,
        auto_delete=True,
        arguments={"x-expires": 60_000},
    )
    dead_letter_queue = Queue(
        name=f"{name}.dead",
        type=QueueType.CLASSIC,
        arguments={"x-expires": 60_000},
    )
    return AioPikaBroker(
        url, exchange=exchange, task_queues=[queue], dead_letter_queue=dead_letter_queue
    )


def test_rabbitmq_delivers_to_an_independent_worker() -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip(
            "Set PAPILIO_TEST_RABBITMQ_URL to run the RabbitMQ integration test."
        )

    async def round_trip() -> None:
        name = f"papilio-test-{uuid4().hex}"
        producer = _broker(url, name)
        worker = _broker(url, name)
        worker.is_worker_process = True
        received: list[int] = []

        async def increment(value: int) -> int:
            result = value + 1
            received.append(result)
            return result

        task = producer.register_task(increment, task_name="increment")
        worker.register_task(increment, task_name="increment")

        assert producer.write_conn is None
        assert worker.read_conn is None

        async with timeout(15):
            try:
                await worker.startup()
                try:
                    await producer.startup()
                    await task.kiq(41)
                    assert not received
                    deliveries = worker.listen()
                    async with aclosing(deliveries):
                        message = await anext(deliveries)
                        receiver = Receiver(worker)
                        await receiver.callback(message, raise_err=True)
                finally:
                    await producer.shutdown()
            finally:
                await worker.shutdown()

        assert received == [42]
        assert producer.write_conn is not None and producer.write_conn.is_closed
        assert worker.read_conn is not None and worker.read_conn.is_closed

    run(round_trip())
