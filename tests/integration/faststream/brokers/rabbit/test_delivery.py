from asyncio import Queue, gather, run, timeout
from uuid import uuid4

from dishka import make_async_container
from faststream import FastStream
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.rabbit import (
    RabbitApp,
    RabbitEvent,
    RabbitExchange,
    RabbitProducer,
    RabbitQueue,
    RabbitRouter,
)
from papilio_tasks.faststream.brokers.rabbit.dishka import RabbitProducerProvider


class OrderPlaced(BaseModel):
    order_id: str


def test_publisher_without_subscribers_reaches_two_feature_routers(
    rabbit_url: str,
) -> None:
    prefix = f"papilio.events.{uuid4().hex[:12]}"
    orders = RabbitExchange(prefix, auto_delete=True)
    order_placed = RabbitEvent(
        OrderPlaced, name="orders.placed", exchange=orders, routing_key="order.placed"
    )
    billing = RabbitRouter(
        queue=RabbitQueue(
            f"{prefix}.billing", auto_delete=True, routing_key="order.placed"
        )
    )
    notifications = RabbitRouter(
        queue=RabbitQueue(
            f"{prefix}.notifications", auto_delete=True, routing_key="order.placed"
        )
    )
    billed: Queue[str] = Queue()
    notified: Queue[str] = Queue()

    @billing.subscriber(order_placed)
    async def create_invoice(event: OrderPlaced) -> None:
        billed.put_nowait(event.order_id)

    @notifications.subscriber(order_placed)
    async def notify(event: OrderPlaced) -> None:
        notified.put_nowait(event.order_id)

    receiver = RabbitApp(rabbit_url)
    receiver.include_router(billing)
    receiver.include_router(notifications)
    broker = receiver.create_broker()
    app = FastStream(broker)
    sender = RabbitApp(rabbit_url)

    async def verify() -> None:
        provider = RabbitProducerProvider(sender)
        container = make_async_container(provider)
        async with timeout(12), app, container:
            producer = await container.get(RabbitProducer)
            assert producer is await container.get(RabbitProducer)
            for order_id in ("ORD-42", "ORD-43"):
                event = OrderPlaced(order_id=order_id)
                await producer.publish(order_placed, event)
                outcomes = await gather(billed.get(), notified.get())
                assert outcomes == [order_id, order_id]

    run(verify())
