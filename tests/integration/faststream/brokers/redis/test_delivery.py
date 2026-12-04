from asyncio import Queue, gather, run, timeout
from uuid import uuid4

import pytest
from dishka import make_async_container
from faststream import FastStream
from faststream.redis import RedisMessage
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.redis import (
    RedisApp,
    RedisEvent,
    RedisProducer,
    RedisRouter,
    StreamSub,
)
from papilio_tasks.faststream.brokers.redis.dishka import RedisProducerProvider


class OrderPlaced(BaseModel):
    order_id: str


def test_redis_modules_consume_the_same_stream_independently(redis_url: str) -> None:
    suffix = uuid4().hex
    stream = f"papilio:orders:{suffix}"
    order_placed = RedisEvent(OrderPlaced, name="orders.placed", stream=stream)
    notice = RedisEvent(OrderPlaced, name="orders.notice", channel=f"{stream}:notice")
    billing = RedisRouter(group="billing", consumer="worker-1")
    notifications = RedisRouter()
    billed: Queue[str] = Queue()
    notified: Queue[list[str]] = Queue()
    announced: Queue[tuple[str, str, str]] = Queue()

    @billing.subscriber(order_placed)
    async def create_invoice(event: OrderPlaced) -> None:
        billed.put_nowait(event.order_id)

    batch = StreamSub(stream, group="notifications", consumer="worker-1", batch=True)

    @notifications.subscriber(order_placed, subscription=batch)
    async def notify(events: list[OrderPlaced]) -> None:
        notified.put_nowait([event.order_id for event in events])

    @notifications.subscriber(notice)
    async def announce(event: OrderPlaced, message: RedisMessage) -> None:
        announced.put_nowait(
            (event.order_id, message.headers["event_type"], message.headers["source"])
        )

    receiver = RedisApp(redis_url)
    receiver.include_router(billing)
    receiver.include_router(notifications)
    with pytest.raises(ValueError, match="already registered"):
        receiver.include_router(billing)
    broker = receiver.create_broker()
    consumer = FastStream(broker)
    sender = RedisApp(redis_url)

    async def verify() -> None:
        provider = RedisProducerProvider(sender)
        container = make_async_container(provider)
        async with timeout(12), consumer, container:
            producer = await container.get(RedisProducer)
            assert producer is await container.get(RedisProducer)
            order = OrderPlaced(order_id="ORD-42")
            entry = await producer.publish(order_placed, order)
            assert isinstance(entry, bytes) and b"-" in entry
            assert await gather(billed.get(), notified.get()) == ["ORD-42", ["ORD-42"]]
            headers = {"source": "orders"}
            assert await producer.publish(notice, order, headers=headers) == 1
            assert await announced.get() == ("ORD-42", "orders.notice", "orders")

    run(verify())
