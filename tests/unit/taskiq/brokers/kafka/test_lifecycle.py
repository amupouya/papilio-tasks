from asyncio import run
from unittest.mock import AsyncMock, patch

import pytest

from papilio_tasks.taskiq.brokers.kafka import AioKafkaBroker, Topic


def test_kafka_closes_both_clients_after_consumer_startup_fails() -> None:
    topic = Topic("billing")
    broker = AioKafkaBroker("127.0.0.1:9092", kafka_topic=topic)
    broker.is_worker_process = True
    producer_start = AsyncMock()
    producer_stop = AsyncMock()
    consumer_start = AsyncMock(side_effect=RuntimeError("Consumer startup failed."))
    consumer_stop = AsyncMock()

    async def verify() -> None:
        with pytest.raises(RuntimeError, match="Consumer startup failed"):
            await broker.startup()
        await broker.shutdown()

    with (
        patch("taskiq_aio_kafka.broker.AIOKafkaProducer") as producer,
        patch("taskiq_aio_kafka.broker.AIOKafkaConsumer") as consumer,
    ):
        producer.return_value.start = producer_start
        producer.return_value.stop = producer_stop
        consumer.return_value.start = consumer_start
        consumer.return_value.stop = consumer_stop
        run(verify())

    producer_stop.assert_awaited_once_with()
    consumer_stop.assert_awaited_once_with()
