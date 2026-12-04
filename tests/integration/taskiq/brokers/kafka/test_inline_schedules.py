from asyncio import create_task, run, timeout, to_thread
from contextlib import aclosing
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from kafka import KafkaConsumer
from kafka.structs import TopicPartition
from taskiq import TaskiqMessage
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq import Cron, Interval, Retry, TaskOptions
from papilio_tasks.taskiq.brokers.kafka import (
    AioKafkaBroker,
    KafkaApp,
    KafkaRouter,
    Topic,
    TopicConfig,
)
from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler


def _end_offsets(servers: str, topics: tuple[str, str]) -> dict[TopicPartition, int]:
    consumer = KafkaConsumer(bootstrap_servers=servers, request_timeout_ms=12_000)
    try:
        partitions = [
            TopicPartition(topic, count) for topic in topics for count in (0, 1)
        ]
        return consumer.end_offsets(partitions)
    finally:
        consumer.close()


def test_kafka_routes_manual_retry_and_beat_through_the_native_partitioner() -> None:
    servers = environ.get("PAPILIO_TEST_KAFKA_SERVERS")
    if servers is None:
        pytest.skip("Set PAPILIO_TEST_KAFKA_SERVERS to verify Kafka task declarations.")

    name = f"papilio-{uuid4().hex}"
    default = f"{name}-billing"
    priority = f"{name}-priority"
    billing = KafkaRouter(topic=default)
    daily: TaskOptions = {
        "name": "billing.close_day",
        "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
        "retry": Retry(1, on=(TimeoutError,)),
        "labels": {"feature": "billing", "level": 2},
    }
    completed: list[str] = []

    @billing.task(**daily)
    async def close_day() -> str:
        completed.append("daily")
        if len(completed) == 1:
            raise TimeoutError("Billing is temporarily unavailable")
        return "closed"

    @billing.task(
        name="billing.refresh", topic=priority, schedule=Interval(300), retry=False
    )
    async def refresh() -> None:
        completed.append("refresh")

    def last_partition(
        _key: bytes | None, partitions: list[int], _available: list[int]
    ) -> int:
        return max(partitions)

    def factory(*, kafka_topic: str, kafka_topics: tuple[str, ...]) -> AioKafkaBroker:
        config = TopicConfig(declare=True, num_partitions=2)
        broker = AioKafkaBroker(
            servers,
            kafka_topic=Topic(kafka_topic, config),
            kafka_topics=[Topic(topic, config) for topic in kafka_topics],
        )
        broker.configure_consumer(group_id=name, auto_offset_reset="earliest")
        broker.configure_producer(partitioner=last_partition)
        return broker

    app = KafkaApp(topic=default, broker_factory=factory)
    app.include_router(billing)
    backend = InmemoryResultBackend[str]()
    worker = app.worker().with_result_backend(backend)
    worker.with_middlewares(SimpleRetryMiddleware(default_retry_label=True))
    worker.is_worker_process = True
    scheduler = Scheduler(app.worker())

    def decode(delivery: bytes) -> TaskiqMessage:
        message = worker.formatter.loads(delivery)
        message.parse_labels()
        return message

    async def verify() -> None:
        async with timeout(30), worker, aclosing(worker.listen()) as deliveries:
            receiver = Receiver(worker)
            async with app.producer() as producer:
                sent = await producer.send(close_day)
                assert_type(sent, AsyncTaskiqTask[str])

            for attempt in (0, 1):
                delivery = await anext(deliveries)
                message = decode(delivery)
                assert message.task_id == sent.task_id
                assert message.task_name == "billing.close_day"
                assert message.labels[worker.task_topic_label] == default
                assert message.labels["feature"] == "billing"
                assert message.labels["level"] == 2
                assert message.labels["max_retries"] == 2
                assert message.labels.get("_retries", 0) == attempt
                assert {"schedule", "schedule_id", "types_of_exceptions"}.isdisjoint(
                    message.labels
                )
                await receiver.callback(delivery, raise_err=True)
            result = await backend.get_result(sent.task_id)
            assert result.raise_for_error().return_value == "closed"

            arguments = SchedulerArgs(scheduler, [], configure_logging=False)
            runtime = create_task(run_scheduler(arguments))
            try:
                scheduled: dict[str, TaskiqMessage] = {}
                for _ in range(2):
                    delivery = await anext(deliveries)
                    message = decode(delivery)
                    scheduled[message.task_name] = message
                    await receiver.callback(delivery, raise_err=True)
                cron = scheduled["billing.close_day"]
                assert cron.labels["schedule_id"] == "daily"
                assert cron.labels[worker.task_topic_label] == default
                interval = scheduled["billing.refresh"]
                assert interval.labels["schedule_id"]
                assert interval.labels[worker.task_topic_label] == priority
                assert interval.labels["retry_on_error"] is False
            finally:
                runtime.cancel()
                await runtime

            offsets = await to_thread(_end_offsets, servers, (default, priority))
            assert offsets == {
                TopicPartition(default, 0): 0,
                TopicPartition(default, 1): 3,
                TopicPartition(priority, 0): 0,
                TopicPartition(priority, 1): 1,
            }
        assert completed[:2] == ["daily", "daily"]
        assert sorted(completed[2:]) == ["daily", "refresh"]

    run(verify())
