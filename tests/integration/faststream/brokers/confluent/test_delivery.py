from asyncio import Queue, gather, run, timeout
from uuid import uuid4

import pytest
from dishka import make_async_container
from faststream.confluent import KafkaMessage
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.confluent import (
    AckPolicy,
    KafkaApp,
    KafkaEvent,
    KafkaProducer,
    KafkaRouter,
)
from papilio_tasks.faststream.brokers.confluent.dishka import KafkaProducerProvider


class OrderPlaced(BaseModel):
    order_id: str


def test_confluent_publisher_reaches_two_consumer_groups(
    kafka_servers: str,
) -> None:
    prefix = f"papilio.events.{uuid4().hex[:12]}"
    order_placed = KafkaEvent(OrderPlaced, name="orders.placed", topic=prefix)
    billing = KafkaRouter(
        group_id=f"{prefix}.billing",
        auto_offset_reset="earliest",
        ack_policy=AckPolicy.NACK_ON_ERROR,
    )
    notifications = KafkaRouter(
        group_id=f"{prefix}.notifications", auto_offset_reset="earliest"
    )
    billed: Queue[tuple[str, bytes | None]] = Queue()
    notified: Queue[tuple[str, bytes | None]] = Queue()

    attempts: dict[str, list[int]] = {}

    @billing.subscriber(order_placed)
    async def create_invoice(event: OrderPlaced, message: KafkaMessage) -> None:
        record = message.raw_message
        assert not isinstance(record, tuple)
        key = record.key()
        assert isinstance(key, bytes)
        offset = record.offset()
        assert offset is not None
        tries = attempts.setdefault(event.order_id, [])
        tries.append(offset)
        if len(tries) == 1:
            raise TimeoutError("Temporary failure")
        billed.put_nowait((event.order_id, key))

    @notifications.subscriber(order_placed)
    async def notify(event: OrderPlaced, message: KafkaMessage) -> None:
        record = message.raw_message
        assert not isinstance(record, tuple)
        key = record.key()
        assert isinstance(key, bytes)
        notified.put_nowait((event.order_id, key))

    receiver = KafkaApp(kafka_servers)
    receiver.include_router(billing)
    receiver.include_router(notifications)
    with pytest.raises(ValueError, match="already has a subscriber in group"):
        receiver.include_router(billing)
    sender = KafkaApp(kafka_servers)

    async def verify() -> None:
        provider = KafkaProducerProvider(sender)
        container = make_async_container(provider)
        async with timeout(28), receiver, container:
            producer = await container.get(KafkaProducer)
            assert producer is await container.get(KafkaProducer)
            for order_id in ("ORD-42", "ORD-43"):
                event = OrderPlaced(order_id=order_id)
                key = order_id.encode()
                confirmation = await producer.publish(order_placed, event, key=key)
                assert confirmation is not None
                outcomes = await gather(billed.get(), notified.get())
                assert outcomes == [(order_id, key), (order_id, key)]
                first, second = attempts[order_id]
                assert first == second

    run(verify())
