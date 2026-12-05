from contextlib import ExitStack
from os import environ
from queue import Queue
from uuid import uuid4

import pytest
from dramatiq import Worker
from dramatiq.middleware import AsyncIO

from papilio_tasks.dramatiq.actors import Actors, register_actors


@pytest.mark.parametrize(
    ("backend", "url_variable"),
    (
        ("rabbitmq", "PAPILIO_TEST_RABBITMQ_URL"),
        ("redis", "PAPILIO_TEST_REDIS_URL"),
    ),
)
def test_native_worker_delivers_from_a_separate_broker(
    backend: str, url_variable: str
) -> None:
    url = environ.get(url_variable)
    if not url:
        pytest.skip(f"Set {url_variable} to test Dramatiq delivery.")

    suffix = uuid4().hex
    if backend == "rabbitmq":
        from dramatiq.brokers.rabbitmq import RabbitmqBroker

        worker_broker = RabbitmqBroker(url=url)
        sender_broker = RabbitmqBroker(url=url)
    else:
        from dramatiq.brokers.redis import RedisBroker

        worker_broker = RedisBroker(url=url, namespace=suffix)
        sender_broker = RedisBroker(url=url, namespace=suffix)

    billing = Actors(queue_name=f"billing_{suffix}")
    notifications = Actors(queue_name=f"mail_{suffix}")
    received = Queue[tuple[str, str]]()

    @billing.actor(max_retries=0)
    def invoice(order_id: str) -> None:
        received.put(("invoice", order_id))

    @notifications.actor(max_retries=0)
    async def receipt(order_id: str) -> None:
        received.put(("receipt", order_id))

    with ExitStack() as cleanup:
        cleanup.callback(worker_broker.close)
        cleanup.callback(sender_broker.close)
        worker_broker.add_middleware(AsyncIO())
        register_actors(worker_broker, billing, notifications)
        invoice_actor = invoice.bind(sender_broker)
        receipt_actor = receipt.bind(sender_broker)

        worker = Worker(worker_broker, worker_threads=1)
        worker.start()
        cleanup.callback(worker.stop, timeout=5000)
        receipt_actor.send("ORD-42")
        invoice_actor.send("ORD-42")
        deliveries = {received.get(timeout=10) for _ in range(2)}
        assert deliveries == {("invoice", "ORD-42"), ("receipt", "ORD-42")}
