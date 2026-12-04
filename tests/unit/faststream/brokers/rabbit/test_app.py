from asyncio import run
from unittest.mock import patch

import pytest
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.rabbit import (
    RabbitApp,
    RabbitBroker,
    RabbitEvent,
    RabbitRouter,
)


class OrderPlaced(BaseModel):
    order_id: str


order_placed = RabbitEvent(
    OrderPlaced, name="orders.placed", exchange="orders", routing_key="order.placed"
)


def test_router_snapshot_is_independent_and_conflicts_are_atomic() -> None:
    orders = RabbitRouter(queue="orders")

    @orders.subscriber(order_placed)
    async def place_order(event: OrderPlaced) -> None: ...

    with patch.object(RabbitBroker, "connect") as connect:
        first = RabbitApp("amqp://unused")
        second = RabbitApp("amqp://unused")
        first.include_router(orders)

        @orders.subscriber(order_placed, queue="archive")
        async def archive_order(event: OrderPlaced) -> None: ...

        second.include_router(orders)
        with pytest.raises(ValueError, match="already has a subscriber"):
            first.include_router(orders)
        connect.assert_not_called()

    first_broker = first.broker
    second_broker = second.broker
    assert isinstance(first_broker, RabbitBroker)
    assert isinstance(second_broker, RabbitBroker)
    assert len(first_broker.subscribers) == 1
    assert len(second_broker.subscribers) == 2
    assert set(first_broker.subscribers).isdisjoint(second_broker.subscribers)


def test_failed_producer_startup_closes_its_broker() -> None:
    app = RabbitApp("amqp://unused")
    error = OSError("Connection lost")

    async def open_producer() -> None:
        async with app.producer():
            pytest.fail("The producer must not start after a connection error.")

    with (
        patch.object(RabbitBroker, "connect", side_effect=error),
        patch.object(RabbitBroker, "stop") as stop,
        pytest.raises(OSError) as exc_info,
    ):
        run(open_producer())

    assert exc_info.value is error
    stop.assert_awaited_once()
