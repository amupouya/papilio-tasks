from asyncio import Queue, gather, run, timeout
from uuid import uuid4

import pytest
from dishka import make_async_container
from faststream import FastStream
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.nats import (
    NatsApp,
    NatsEvent,
    NatsProducer,
    NatsRouter,
)
from papilio_tasks.faststream.brokers.nats.dishka import NatsProducerProvider


class OrderPlaced(BaseModel):
    order_id: str


def test_core_nats_delivers_to_independent_module_queue_groups(nats_url: str) -> None:
    subject = f"papilio.orders.{uuid4().hex}"
    order_placed = NatsEvent(OrderPlaced, name="orders.placed", subject=subject)
    billing = NatsRouter(queue="billing")
    notifications = NatsRouter(queue="notifications")
    billed: Queue[str] = Queue()
    notified: Queue[str] = Queue()

    @billing.subscriber(order_placed)
    async def create_invoice(event: OrderPlaced) -> None:
        billed.put_nowait(event.order_id)

    @notifications.subscriber(order_placed)
    async def notify(event: OrderPlaced) -> None:
        notified.put_nowait(event.order_id)

    receiver = NatsApp(nats_url)
    receiver.include_router(billing)
    receiver.include_router(notifications)
    with pytest.raises(ValueError, match="already registered"):
        receiver.include_router(billing)
    broker = receiver.create_broker()
    consumer = FastStream(broker)
    sender = NatsApp(nats_url)

    async def verify() -> None:
        provider = NatsProducerProvider(sender)
        container = make_async_container(provider)
        async with timeout(12), consumer, container:
            connection = await broker.connect()
            await connection.flush()
            producer = await container.get(NatsProducer)
            assert producer is await container.get(NatsProducer)
            for order_id in ("ORD-42", "ORD-43"):
                event = OrderPlaced(order_id=order_id)
                assert await producer.publish(order_placed, event) is None
                assert await gather(billed.get(), notified.get()) == [
                    order_id,
                    order_id,
                ]

    run(verify())
