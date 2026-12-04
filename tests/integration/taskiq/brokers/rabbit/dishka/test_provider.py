from asyncio import gather, run, timeout
from contextlib import AsyncExitStack, aclosing
from os import environ
from uuid import uuid4

import pytest
from dishka import make_async_container
from taskiq.receiver import Receiver

from papilio_tasks.taskiq.brokers.rabbit import (
    AioPikaBroker,
    Exchange,
    Queue,
    RabbitApp,
    RabbitProducer,
    RabbitRouter,
)
from papilio_tasks.taskiq.brokers.rabbit.dishka import RabbitProducerProvider


def test_dishka_shares_producer_across_requests_and_closes_its_connection() -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip(
            "Set PAPILIO_TEST_RABBITMQ_URL to run the RabbitMQ integration test."
        )

    async def verify() -> None:
        received: list[str] = []
        brokers: list[AioPikaBroker] = []

        def factory(url: str, exchange: Exchange, queues: list[Queue]) -> AioPikaBroker:
            broker = AioPikaBroker(url, exchange=exchange, task_queues=queues)
            brokers.append(broker)
            return broker

        name = f"producer-{uuid4().hex}"
        rabbit = RabbitApp(url, exchange=name, queue=name, broker_factory=factory)
        router = RabbitRouter()

        @router.task
        async def record(value: str) -> None:
            received.append(value)

        rabbit.include_router(router)
        worker = rabbit.create_broker()
        worker.is_worker_process = True

        provider = RabbitProducerProvider(rabbit)
        container = make_async_container(provider)

        async def resolve() -> RabbitProducer:
            async with container() as request:
                producer = await request.get(RabbitProducer)
                assert isinstance(producer, RabbitProducer)
                return producer

        async with timeout(15), AsyncExitStack() as stack:
            stack.push_async_callback(worker.shutdown)
            stack.push_async_callback(container.close)
            assert brokers == [worker]
            await worker.startup()

            first, second = await gather(resolve(), resolve())
            assert first is second
            worker_broker, producer_broker = brokers
            assert worker_broker is worker
            connection = producer_broker.write_conn
            assert connection is not None and not connection.is_closed

            await first.send(record, "INV-42")
            deliveries = worker.listen()
            async with aclosing(deliveries):
                message = await anext(deliveries)
                receiver = Receiver(worker)
                await receiver.callback(message, raise_err=True)

        assert received == ["INV-42"]
        assert connection.is_closed

    run(verify())
