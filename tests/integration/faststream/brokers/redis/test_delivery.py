from asyncio import Queue, gather, run, timeout
from uuid import uuid4

import pytest
from dishka import make_async_container
from faststream.redis import RedisMessage
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.redis_list import (
    RedisListApp,
    RedisListEvent,
    RedisListRouter,
)
from papilio_tasks.faststream.brokers.redis_pubsub import (
    RedisPubSubApp,
    RedisPubSubEvent,
    RedisPubSubRouter,
)
from papilio_tasks.faststream.brokers.redis_stream import (
    AckPolicy,
    RedisStreamApp,
    RedisStreamEvent,
    RedisStreamProducer,
    RedisStreamRouter,
    StreamSub,
)
from papilio_tasks.faststream.brokers.redis_stream.dishka import (
    RedisStreamProducerProvider,
)


class OrderPlaced(BaseModel):
    order_id: str


def test_redis_list_producer_delivers_to_its_list_subscriber(redis_url: str) -> None:
    event = RedisListEvent(
        OrderPlaced, name="orders.placed", list=f"papilio:orders:{uuid4().hex}"
    )
    router = RedisListRouter()
    received: Queue[str] = Queue()

    @router.subscriber(event)
    async def create_invoice(order: OrderPlaced) -> None:
        received.put_nowait(order.order_id)

    app = RedisListApp(redis_url)
    app.include_router(router)

    async def verify() -> None:
        async with timeout(12), app, app.producer() as producer:
            assert await producer.publish(event, OrderPlaced(order_id="ORD-42")) == 1
            assert await received.get() == "ORD-42"

    run(verify())


def test_redis_modules_consume_the_same_stream_independently(redis_url: str) -> None:
    suffix = uuid4().hex
    stream = f"papilio:orders:{suffix}"
    order_placed = RedisStreamEvent(OrderPlaced, name="orders.placed", stream=stream)
    notice = RedisPubSubEvent(
        OrderPlaced, name="orders.notice", channel=f"{stream}:notice"
    )
    billing = RedisStreamRouter(group="billing", consumer="worker-1")
    notifications = RedisStreamRouter()
    announcements = RedisPubSubRouter()
    billed: Queue[str] = Queue()
    notified: Queue[list[str]] = Queue()
    announced: Queue[tuple[str, str, str]] = Queue()
    attempts: list[str] = []
    claim = StreamSub(
        stream, group="billing", consumer="worker-1", claim_min_idle_time=200
    )

    @billing.subscriber(
        order_placed, subscription=claim, ack_policy=AckPolicy.NACK_ON_ERROR
    )
    async def create_invoice(event: OrderPlaced) -> None:
        attempts.append(event.order_id)
        if len(attempts) == 1:
            raise TimeoutError("Temporary failure")
        billed.put_nowait(event.order_id)

    batch = StreamSub(stream, group="notifications", consumer="worker-1", batch=True)

    @notifications.subscriber(order_placed, subscription=batch)
    async def notify(events: list[OrderPlaced]) -> None:
        notified.put_nowait([event.order_id for event in events])

    @announcements.subscriber(notice)
    async def announce(event: OrderPlaced, message: RedisMessage) -> None:
        announced.put_nowait(
            (event.order_id, message.headers["event_type"], message.headers["source"])
        )

    receiver = RedisStreamApp(redis_url)
    live = RedisPubSubApp(redis_url)
    live.include_router(announcements)
    receiver.include_router(billing)
    receiver.include_router(notifications)
    with pytest.raises(ValueError, match="already registered"):
        receiver.include_router(billing)
    sender = RedisStreamApp(redis_url)

    async def verify() -> None:
        provider = RedisStreamProducerProvider(sender)
        container = make_async_container(provider)
        async with timeout(12), receiver, live, container, live.producer() as pubsub:
            producer = await container.get(RedisStreamProducer)
            assert producer is await container.get(RedisStreamProducer)
            order = OrderPlaced(order_id="ORD-42")
            entry = await producer.publish(order_placed, order, maxlen=100)
            assert b"-" in entry
            assert await gather(billed.get(), notified.get()) == ["ORD-42", ["ORD-42"]]
            assert attempts == ["ORD-42", "ORD-42"]
            headers = {"source": "orders"}
            assert await pubsub.publish(notice, order, headers=headers) == 1
            assert await announced.get() == ("ORD-42", "orders.notice", "orders")

    run(verify())
