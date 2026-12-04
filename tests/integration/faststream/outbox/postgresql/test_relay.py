from asyncio import Queue, run, sleep, timeout
from contextlib import AsyncExitStack
from uuid import uuid4

import pytest
from dishka import Provider, Scope, make_async_container
from faststream import FastStream
from faststream.rabbit import RabbitMessage
from faststream_outbox import OutboxBroker
from pydantic import BaseModel
from sqlalchemy import Column, MetaData, String, Table, insert, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from papilio_tasks.faststream.brokers.rabbit import (
    RabbitApp,
    RabbitEvent,
    RabbitExchange,
    RabbitQueue,
    RabbitRouter,
)
from papilio_tasks.faststream.outbox.postgresql import (
    OutboxWriter,
    PostgresOutbox,
    make_outbox_table,
)
from papilio_tasks.faststream.outbox.postgresql.dishka import OutboxWriterProvider


class OrderPlaced(BaseModel):
    order_id: str


class StockReserved(BaseModel):
    sku: str


class Rollback(Exception):
    pass


def test_outbox_uses_existing_session_and_relays_stored_destinations(
    postgres_dsn: str, rabbit_url: str
) -> None:
    suffix = uuid4().hex[:12]
    metadata = MetaData()
    orders = Table(f"orders_{suffix}", metadata, Column("id", String, primary_key=True))
    table = make_outbox_table(metadata, table_name=f"outbox_{suffix}")
    outbox = PostgresOutbox(table=table, batch_size=2)

    order_exchange = RabbitExchange(f"{suffix}.orders", auto_delete=True)
    stock_exchange = RabbitExchange(f"{suffix}.inventory", auto_delete=True)
    order_placed = RabbitEvent(
        OrderPlaced,
        name="orders.placed.v1",
        exchange=order_exchange,
        routing_key="placed",
    )
    stock_reserved = RabbitEvent(
        StockReserved,
        name="inventory.stock-reserved.v1",
        exchange=stock_exchange,
        routing_key="reserved",
    )
    router = RabbitRouter()
    deliveries: Queue[tuple[str, str, str]] = Queue()
    orders_queue = RabbitQueue(
        f"{suffix}.billing", routing_key="placed", auto_delete=True
    )
    stock_queue = RabbitQueue(
        f"{suffix}.stock", routing_key="reserved", auto_delete=True
    )

    @router.subscriber(order_placed, queue=orders_queue)
    async def receive_order(event: OrderPlaced, message: RabbitMessage) -> None:
        deliveries.put_nowait(
            (order_placed.name, event.order_id, message.headers["event_id"])
        )

    @router.subscriber(stock_reserved, queue=stock_queue)
    async def receive_stock(event: StockReserved, message: RabbitMessage) -> None:
        deliveries.put_nowait(
            (stock_reserved.name, event.sku, message.headers["event_id"])
        )

    receiver = RabbitApp(rabbit_url)
    receiver.include_router(router)
    receiver_broker = receiver.create_broker()
    consumer = FastStream(receiver_broker)
    sender = RabbitApp(rabbit_url)

    async def verify() -> None:
        url = make_url(postgres_dsn).set(drivername="postgresql+asyncpg")
        engine = create_async_engine(url)
        sessions = async_sessionmaker(engine)
        relay = outbox.create_relay(engine, target=sender, max_workers=2)
        legacy_writer = OutboxBroker(outbox_table=table)

        session_provider = Provider(scope=Scope.REQUEST)
        session_provider.from_context(provides=AsyncSession)
        writer_provider = OutboxWriterProvider(outbox)
        container = make_async_container(session_provider, writer_provider)

        async def write(order_id: str) -> None:
            async with (
                sessions.begin() as session,
                container(context={AsyncSession: session}) as request,
            ):
                writer = await request.get(OutboxWriter)
                await session.execute(insert(orders).values(id=order_id))
                event = OrderPlaced(order_id=order_id)
                await writer.publish(order_placed, event)
                await writer.publish_many(
                    stock_reserved,
                    (StockReserved(sku=f"SKU-{index}") for index in range(3)),
                )
                if order_id == "rollback":
                    raise Rollback

        try:
            async with engine.begin() as connection:
                await connection.run_sync(metadata.create_all)

            async with timeout(15), AsyncExitStack() as stack:
                await stack.enter_async_context(container)
                stack.push_async_callback(receiver_broker.stop)
                await receiver_broker.connect()
                await receiver_broker.declare_exchange(order_exchange)
                await receiver_broker.declare_exchange(stock_exchange)
                await stack.enter_async_context(relay)

                with pytest.raises(Rollback):
                    await write("rollback")

                async with sessions() as observer:
                    assert (await observer.scalars(select(orders.c.id))).all() == []
                    assert (await observer.scalars(select(table.c.id))).all() == []

                await write("ORD-42")
                async with sessions.begin() as session:
                    await legacy_writer.publish(
                        OrderPlaced(order_id="LEGACY"),
                        queue="outgoing",
                        session=session,
                        headers={
                            "papilio-event-name": order_placed.name,
                            "papilio-rabbit-exchange": order_exchange.name,
                            "papilio-rabbit-routing-key": "placed",
                        },
                    )
                failed = select(table.c.id).where(table.c.attempts_count > 0)
                while True:
                    async with sessions() as observer:
                        if await observer.scalar(failed) is not None:
                            assert (
                                len((await observer.scalars(select(table.c.id))).all())
                                == 5
                            )
                            break
                    await sleep(0.02)

                await consumer.start()
                rows = [await deliveries.get() for _ in range(5)]
                assert {row[:2] for row in rows} == {
                    (order_placed.name, "ORD-42"),
                    (order_placed.name, "LEGACY"),
                    (stock_reserved.name, "SKU-0"),
                    (stock_reserved.name, "SKU-1"),
                    (stock_reserved.name, "SKU-2"),
                }
                assert len({row[2] for row in rows}) == 5

                while True:
                    async with sessions() as observer:
                        if not (await observer.scalars(select(table.c.id))).all():
                            break
                    await sleep(0.02)

                async with sessions() as observer:
                    assert (await observer.scalars(select(orders.c.id))).all() == [
                        "ORD-42"
                    ]
        finally:
            async with engine.begin() as connection:
                await connection.run_sync(metadata.drop_all)
            await engine.dispose()

    run(verify())
