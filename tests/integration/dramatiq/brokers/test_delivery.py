from __future__ import annotations

from collections.abc import Callable
from os import environ
from threading import Event
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from dramatiq import Worker
from dramatiq.middleware import AsyncIO

from papilio_tasks.dramatiq import ActorRouter, Retry

if TYPE_CHECKING:
    from papilio_tasks.dramatiq.brokers.rabbitmq import RabbitmqBroker
    from papilio_tasks.dramatiq.brokers.redis import RedisBroker


def _check_delivery(create_broker: Callable[[], RabbitmqBroker | RedisBroker]) -> None:
    queue_name = f"papilio-{uuid4().hex}"
    router = ActorRouter(queue_name=queue_name)
    received: list[str] = []
    complete = Event()

    @router.actor(max_retries=1)
    async def invoice(order_id: str) -> None:
        received.append(order_id)
        if len(received) == 1:
            raise Retry(delay=20)
        complete.set()

    consumer = create_broker()
    consumer.add_middleware(AsyncIO())
    consumer.include_router(router)
    producer = create_broker()
    worker = Worker(consumer, queues={queue_name}, worker_threads=1, worker_timeout=60)
    worker.start()
    try:
        producer.enqueue(invoice.message("42"))  # pyright: ignore[reportUnknownMemberType]
        assert complete.wait(10)
        assert received == ["42", "42"]
    finally:
        worker.stop()
        producer.close()
        consumer.close()


def test_rabbitmq_delivers_to_an_async_actor() -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL for RabbitMQ delivery.")
    pytest.importorskip("pika")
    from papilio_tasks.dramatiq.brokers.rabbitmq import RabbitmqBroker

    def broker() -> RabbitmqBroker:
        return RabbitmqBroker(url=url, confirm_delivery=True)

    _check_delivery(broker)


def test_redis_delivers_to_an_async_actor() -> None:
    url = environ.get("PAPILIO_TEST_REDIS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL for Redis delivery.")
    pytest.importorskip("redis")
    from papilio_tasks.dramatiq.brokers.redis import RedisBroker

    namespace = f"papilio-{uuid4().hex}"

    def broker() -> RedisBroker:
        return RedisBroker(url=url, namespace=namespace)

    _check_delivery(broker)
