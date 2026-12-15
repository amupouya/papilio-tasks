from asyncio import run
from typing import cast
from unittest.mock import create_autospec

import pytest

from papilio_tasks.taskiq import Retry
from papilio_tasks.taskiq.brokers.redis_list import (
    ListQueueBroker,
    RedisListApp,
    RedisListRouter,
)


def test_redis_producer_closes_broker_after_startup_failure() -> None:
    broker = create_autospec(ListQueueBroker, instance=True, spec_set=True)
    broker.startup.side_effect = RuntimeError("Startup failed.")
    native_broker = cast(ListQueueBroker, broker)

    def factory(*, queue_name: str) -> ListQueueBroker:
        assert queue_name == "billing"
        return native_broker

    app = RedisListApp(queue="billing", broker_factory=factory)

    async def verify() -> None:
        async with app.producer():
            pytest.fail("The app yielded a producer after startup failure.")

    with pytest.raises(RuntimeError, match="Startup failed"):
        run(verify())
    broker.shutdown.assert_awaited_once_with()


@pytest.mark.parametrize("label", ["queue_name", "max_retries"])
def test_redis_rejects_conflicting_labels_before_committing_routes(label: str) -> None:
    broker = create_autospec(ListQueueBroker, instance=True, spec_set=True)

    def factory(*, queue_name: str) -> ListQueueBroker:
        return cast(ListQueueBroker, broker)

    app = RedisListApp(queue="billing", broker_factory=factory)
    invalid = RedisListRouter()

    @invalid.task(name="billing.first")
    def first() -> None:
        return

    @invalid.task(retry=Retry(1), labels={label: "conflict"})
    def rejected() -> None:
        return

    with pytest.raises(ValueError, match=f"reserved labels.*{label}"):
        app.include_router(invalid)

    valid = RedisListRouter()
    valid.task(first, name="billing.first")
    app.include_router(valid)
    broker.register_task.assert_not_called()


def test_rejected_router_leaves_both_registration_indexes_unchanged() -> None:
    app = RedisListApp("redis://localhost", queue="billing")
    initial = RedisListRouter()

    @initial.task(name="existing")
    def existing() -> None:
        pass

    def new() -> None:
        pass

    app.include_router(initial)
    for conflict, name in [(existing, "other"), (new, "existing")]:
        invalid = RedisListRouter()
        invalid.task(new, name="new")
        invalid.task(conflict, name=name)
        with pytest.raises(ValueError, match="already registered"):
            app.include_router(invalid)

    accepted = RedisListRouter()
    accepted.task(new, name="new")
    app.include_router(accepted)
    with pytest.raises(ValueError, match="already registered"):
        app.include_router(accepted)
