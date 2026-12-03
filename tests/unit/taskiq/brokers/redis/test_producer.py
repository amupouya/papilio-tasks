from asyncio import run
from typing import cast
from unittest.mock import create_autospec

import pytest

from papilio_tasks.taskiq.brokers.redis import ListQueueBroker, RedisApp


def test_redis_producer_closes_broker_after_startup_failure() -> None:
    broker = create_autospec(ListQueueBroker, instance=True, spec_set=True)
    broker.startup.side_effect = RuntimeError("Startup failed.")
    native_broker = cast(ListQueueBroker, broker)

    def factory(*, queue_name: str) -> ListQueueBroker:
        assert queue_name == "billing"
        return native_broker

    app = RedisApp(queue="billing", broker_factory=factory)

    async def verify() -> None:
        async with app.producer():
            pytest.fail("The app yielded a producer after startup failure.")

    with pytest.raises(RuntimeError, match="Startup failed"):
        run(verify())
    broker.shutdown.assert_awaited_once_with()
