from __future__ import annotations

from collections.abc import Callable
from os import environ
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

if TYPE_CHECKING:
    from papilio_tasks.dramatiq.brokers.rabbitmq import RabbitmqBroker
    from papilio_tasks.dramatiq.brokers.redis import RedisBroker


@pytest.fixture(params=["rabbitmq", "redis"])
def make_broker(
    request: pytest.FixtureRequest,
) -> Callable[[], RabbitmqBroker | RedisBroker]:
    if request.param == "rabbitmq":
        url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
        if url is None:
            pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL for RabbitMQ delivery.")
        pytest.importorskip("pika")
        from papilio_tasks.dramatiq.brokers.rabbitmq import RabbitmqBroker

        def rabbitmq_broker() -> RabbitmqBroker:
            return RabbitmqBroker(url=url, confirm_delivery=True)

        return rabbitmq_broker

    url = environ.get("PAPILIO_TEST_REDIS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL for Redis delivery.")
    pytest.importorskip("redis")
    from papilio_tasks.dramatiq.brokers.redis import RedisBroker

    namespace = f"papilio-{uuid4().hex}"

    def redis_broker() -> RedisBroker:
        return RedisBroker(url=url, namespace=namespace)

    return redis_broker
