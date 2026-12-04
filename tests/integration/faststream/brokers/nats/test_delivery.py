from asyncio import Queue, gather, run, timeout
from collections import defaultdict
from uuid import uuid4

import pytest
from dishka import make_async_container
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.nats import (
    AckPolicy,
    ConsumerConfig,
    JStream,
    NatsApp,
    NatsBroker,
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
    broker = receiver.broker
    assert isinstance(broker, NatsBroker)
    sender = NatsApp(nats_url)

    async def verify() -> None:
        provider = NatsProducerProvider(sender)
        container = make_async_container(provider)
        async with timeout(12), receiver, container:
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


def test_jetstream_redelivers_and_emits_advisory_at_the_native_limit(
    nats_url: str,
) -> None:
    suffix = uuid4().hex[:12]
    subject = f"papilio.retry.{suffix}"
    stream_name = f"RETRY_{suffix}"
    stream = JStream(stream_name, subjects=[subject])
    event = NatsEvent(str, name="orders.retry", subject=subject, stream=stream)
    router = NatsRouter()
    attempts: defaultdict[str, int] = defaultdict(int)
    received: Queue[str] = Queue()
    policy = ConsumerConfig(max_deliver=2)

    @router.subscriber(
        event,
        durable="billing",
        config=policy,
        pull_sub=True,
        ack_policy=AckPolicy.NACK_ON_ERROR,
    )
    async def process(order: str) -> None:
        attempts[order] += 1
        if order == "exhaust" or attempts[order] == 1:
            raise TimeoutError("Temporary failure")
        received.put_nowait(order)

    app = NatsApp(nats_url)
    app.include_router(router)
    broker = app.broker
    assert isinstance(broker, NatsBroker)

    async def verify() -> None:
        async with timeout(15), app, app.producer() as producer:
            client = await broker.connect()
            advisory_subject = (
                f"$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.{stream_name}.billing"
            )
            advisory = await client.subscribe(advisory_subject)  # pyright: ignore[reportUnknownMemberType]
            await client.flush()
            try:
                await producer.publish(event, "recover")
                assert await received.get() == "recover"
                assert attempts["recover"] == 2
                await producer.publish(event, "exhaust")
                delivered = await advisory.next_msg(timeout=10)
                assert delivered.subject == advisory_subject
                assert attempts["exhaust"] == 2
            finally:
                await advisory.unsubscribe()
                jetstream = client.jetstream()  # pyright: ignore[reportUnknownMemberType]
                await jetstream.delete_stream(stream_name)

    run(verify())
