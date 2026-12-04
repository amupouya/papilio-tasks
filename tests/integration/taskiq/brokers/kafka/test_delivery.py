from asyncio import TaskGroup, run, timeout, to_thread
from contextlib import AsyncExitStack, aclosing
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from kafka.admin import KafkaAdminClient
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.kafka import (
    AioKafkaBroker,
    KafkaApp,
    KafkaRouter,
    Topic,
    TopicConfig,
)


async def _consume(broker: AioKafkaBroker, count: int) -> None:
    receiver = Receiver(broker)
    async with aclosing(broker.listen()) as deliveries:
        for _ in range(count):
            message = await anext(deliveries)
            await receiver.callback(message, raise_err=True)


def _partition_count(servers: str, topic: str) -> int:
    admin = KafkaAdminClient(bootstrap_servers=servers)
    try:
        [description] = admin.describe_topics([topic])
        return len(description["partitions"])
    finally:
        admin.close()


def test_kafka_routes_topics_and_resumes_a_committed_consumer_group() -> None:
    servers = environ.get("PAPILIO_TEST_KAFKA_SERVERS")
    if servers is None:
        pytest.skip("Set PAPILIO_TEST_KAFKA_SERVERS to run the Kafka integration test.")

    name = f"papilio-{uuid4().hex}"
    default = f"{name}-default"
    billing = f"{name}-billing"
    priority = f"{name}-priority"
    brokers: list[AioKafkaBroker] = []
    received: list[tuple[str, int]] = []

    def config(topic: str) -> Topic:
        partitions = 2 if topic == priority else 1
        settings = TopicConfig(declare=True, num_partitions=partitions)
        return Topic(topic, settings)

    def factory(*, kafka_topic: str, kafka_topics: tuple[str, ...]) -> AioKafkaBroker:
        main_topic = config(kafka_topic)
        extra_topics = [config(topic) for topic in kafka_topics]
        broker = AioKafkaBroker(
            servers, kafka_topic=main_topic, kafka_topics=extra_topics
        )
        broker.configure_consumer(
            group_id=name, auto_offset_reset="earliest", auto_commit_interval_ms=50
        )
        brokers.append(broker)
        return broker

    app = KafkaApp(topic=default, broker_factory=factory)
    reports = KafkaRouter()
    invoices = KafkaRouter(topic=billing)

    @reports.task
    async def report(value: int) -> int:
        received.append((default, value))
        return value

    @invoices.task
    async def invoice(value: int) -> None:
        received.append((billing, value))

    @invoices.task(topic=priority)
    async def retry(value: int) -> None:
        received.append((priority, value))

    app.include_router(reports)
    app.include_router(invoices)
    assert not brokers

    async def verify() -> None:
        async with timeout(40), app.producer() as producer:
            assert await to_thread(_partition_count, servers, priority) == 2
            job = await producer.send(report, value=1)
            assert_type(job, AsyncTaskiqTask[int])
            await producer.send(invoice, value=2)
            await producer.send(retry, value=3)
            override = producer.kicker(invoice).with_topic(default)
            await override.kiq(value=4)

            combined = app.create_broker(topics=(default, billing))
            dedicated = app.create_broker(topics=priority)
            assert combined.topics == (default, billing)
            assert dedicated.topics == (priority,)

            async with AsyncExitStack() as stack:
                for worker in (combined, dedicated):
                    worker.is_worker_process = True
                    await stack.enter_async_context(worker)
                async with TaskGroup() as listeners:
                    listeners.create_task(_consume(combined, 3))
                    listeners.create_task(_consume(dedicated, 1))

            assert sorted(received) == sorted(
                [(default, 1), (billing, 2), (priority, 3), (billing, 4)]
            )
            assert len(brokers) == 3

            await producer.send(report, value=5)
            restarted = app.create_broker(topics=default)
            restarted.is_worker_process = True
            async with restarted:
                await _consume(restarted, 1)

        assert received[-1] == (default, 5)

    run(verify())
