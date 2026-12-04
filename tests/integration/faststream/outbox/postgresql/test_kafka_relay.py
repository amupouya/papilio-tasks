from asyncio import Queue, run, sleep, timeout
from uuid import uuid4

import pytest
from faststream import FastStream
from faststream.kafka import KafkaMessage
from pydantic import BaseModel
from sqlalchemy import MetaData, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from papilio_tasks.faststream.brokers.confluent import KafkaApp as ConfluentApp
from papilio_tasks.faststream.brokers.kafka import KafkaApp, KafkaEvent, KafkaRouter
from papilio_tasks.faststream.outbox.postgresql import PostgresOutbox, make_outbox_table


class OrderPlaced(BaseModel):
    order_id: str


class StockReserved(BaseModel):
    sku: str


@pytest.mark.parametrize("target_factory", [KafkaApp, ConfluentApp])
def test_outbox_routes_stored_payloads_to_two_kafka_topics(
    postgres_dsn: str,
    kafka_servers: str,
    target_factory: type[KafkaApp] | type[ConfluentApp],
) -> None:
    suffix = uuid4().hex[:12]
    metadata = MetaData()
    table = make_outbox_table(metadata, table_name=f"outbox_{suffix}")
    outbox = PostgresOutbox(table=table, queue="kafka-events")
    order_placed = KafkaEvent(
        OrderPlaced,
        name="orders.placed",
        topic=f"{suffix}.orders",
        key=b"orders",
    )
    stock_reserved = KafkaEvent(
        StockReserved,
        name="inventory.stock-reserved",
        topic=f"{suffix}.inventory",
        key=b"",
    )
    router = KafkaRouter(group_id=f"{suffix}.reader", auto_offset_reset="earliest")
    deliveries: Queue[tuple[str, str, bytes | None, str]] = Queue()

    @router.subscriber(order_placed)
    async def receive_order(event: OrderPlaced, message: KafkaMessage) -> None:
        record = message.raw_message
        assert not isinstance(record, tuple)
        key = record.key
        assert isinstance(key, bytes)
        deliveries.put_nowait(
            (
                "orders.placed",
                event.order_id,
                key,
                message.headers["event_id"],
            )
        )

    @router.subscriber(stock_reserved)
    async def receive_stock(event: StockReserved, message: KafkaMessage) -> None:
        record = message.raw_message
        assert not isinstance(record, tuple)
        key = record.key
        assert isinstance(key, bytes)
        deliveries.put_nowait(
            (
                "inventory.stock-reserved",
                event.sku,
                key,
                message.headers["event_id"],
            )
        )

    receiver = KafkaApp(kafka_servers)
    receiver.include_router(router)
    receiver_broker = receiver.create_broker()
    consumer = FastStream(receiver_broker)
    sender = target_factory(kafka_servers)

    async def verify() -> None:
        url = make_url(postgres_dsn).set(drivername="postgresql+asyncpg")
        engine = create_async_engine(url)
        sessions = async_sessionmaker(engine)
        relay = outbox.create_relay(engine, target=sender)

        try:
            async with engine.begin() as connection:
                await connection.run_sync(metadata.create_all)

            # Close the writing transaction before starting any relay.
            async with sessions.begin() as session:
                writer = outbox.writer(session)
                order = OrderPlaced(order_id="ORD-42")
                await writer.publish(order_placed, order)
                await writer.publish_many(stock_reserved, [StockReserved(sku="SKU-9")])

            async with timeout(28), consumer, relay:
                first = await deliveries.get()
                second = await deliveries.get()
                assert {first[:3], second[:3]} == {
                    ("orders.placed", "ORD-42", b"orders"),
                    ("inventory.stock-reserved", "SKU-9", b""),
                }
                assert first[3] and second[3] and first[3] != second[3]

                while True:
                    async with sessions() as observer:
                        if not (await observer.scalars(select(table.c.id))).all():
                            break
                    await sleep(0.02)
        finally:
            async with engine.begin() as connection:
                await connection.run_sync(metadata.drop_all)
            await engine.dispose()

    run(verify())
