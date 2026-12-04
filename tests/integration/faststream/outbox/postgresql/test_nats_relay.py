from asyncio import Queue, run, sleep, timeout
from uuid import uuid4

import pytest
from faststream import FastStream
from faststream.nats import NatsMessage
from pydantic import BaseModel
from sqlalchemy import MetaData, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from papilio_tasks.faststream.brokers.nats import (
    JStream,
    NatsApp,
    NatsEvent,
    NatsRouter,
)
from papilio_tasks.faststream.outbox.postgresql import PostgresOutbox, make_outbox_table


class OrderPlaced(BaseModel):
    order_id: str


def test_outbox_waits_for_jetstream_and_preserves_delivery_metadata(
    postgres_dsn: str, nats_url: str
) -> None:
    suffix = uuid4().hex[:12]
    metadata = MetaData()
    table = make_outbox_table(metadata, table_name=f"outbox_{suffix}")
    outbox = PostgresOutbox(table=table, queue="nats-events")
    subject = f"papilio.orders.{suffix}"
    stream = JStream(f"ORDERS_{suffix}", subjects=[subject], duplicate_window=20)
    order_placed = NatsEvent(
        OrderPlaced, name="orders.placed", subject=subject, stream=stream
    )
    core_order = NatsEvent(OrderPlaced, name="orders.core", subject=f"{subject}.core")
    router = NatsRouter()
    deliveries: Queue[tuple[str, str, str, str]] = Queue()

    @router.subscriber(order_placed, durable="billing", pull_sub=True)
    async def receive(event: OrderPlaced, message: NatsMessage) -> None:
        deliveries.put_nowait(
            (
                event.order_id,
                message.headers["event_type"],
                message.headers["event_id"],
                message.headers["Nats-Msg-Id"],
            )
        )

    receiver = NatsApp(nats_url)
    receiver.include_router(router)
    broker = receiver.create_broker()
    consumer = FastStream(broker)
    sender = NatsApp(nats_url)

    async def verify() -> None:
        url = make_url(postgres_dsn).set(drivername="postgresql+asyncpg")
        engine = create_async_engine(url)
        sessions = async_sessionmaker(engine)
        relay = outbox.create_relay(engine, target=sender)
        order = OrderPlaced(order_id="ORD-42")

        try:
            async with engine.begin() as connection:
                await connection.run_sync(metadata.create_all)

            async with sessions.begin() as session:
                writer = outbox.writer(session)
                with pytest.raises(ValueError, match="requires a JetStream stream"):
                    await writer.publish(core_order, order)
                await writer.publish(order_placed, order)

            async with sessions() as session:
                rows = await session.scalars(select(table.c.id))
                assert len(rows.all()) == 1

            async with timeout(22), relay:
                retry_pending = select(table.c.id).where(
                    table.c.deliveries_count >= 1, table.c.acquired_token.is_(None)
                )
                while True:
                    async with sessions() as session:
                        if await session.scalar(retry_pending) is not None:
                            break
                    await sleep(0.1)

                # The relay has already tried to send before the stream existed.
                async with consumer:
                    order_id, name, event_id, deduplication_id = await deliveries.get()
                    assert (order_id, name) == ("ORD-42", "orders.placed")
                    assert event_id and deduplication_id == event_id

                    while True:
                        async with sessions() as session:
                            if not (await session.scalars(select(table.c.id))).all():
                                break
                        await sleep(0.1)
        finally:
            try:
                async with engine.begin() as connection:
                    await connection.run_sync(metadata.drop_all)
            finally:
                await engine.dispose()

    run(verify())
