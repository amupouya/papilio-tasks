from asyncio import Queue, run, sleep, timeout
from uuid import uuid4

import pytest
from faststream import FastStream
from faststream.redis import RedisMessage
from pydantic import BaseModel
from redis.asyncio import Redis
from sqlalchemy import MetaData, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from papilio_tasks.faststream.brokers.redis import RedisApp, RedisEvent, RedisRouter
from papilio_tasks.faststream.outbox.postgresql import PostgresOutbox, make_outbox_table


class OrderPlaced(BaseModel):
    order_id: str


def test_redis_outbox_retries_a_failed_enqueue_and_confirms_list_and_stream(
    postgres_dsn: str, redis_url: str
) -> None:
    suffix = uuid4().hex[:12]
    metadata = MetaData()
    table = make_outbox_table(metadata, table_name=f"outbox_{suffix}")
    outbox = PostgresOutbox(table=table, queue="redis-events")
    jobs = RedisEvent(OrderPlaced, name="orders.jobs", list=f"papilio:jobs:{suffix}")
    updates = RedisEvent(
        OrderPlaced, name="orders.updates", stream=f"papilio:updates:{suffix}"
    )
    transient = RedisEvent(
        OrderPlaced, name="orders.notice", channel=f"papilio:notice:{suffix}"
    )
    deliveries: Queue[tuple[str, str, str]] = Queue()
    router = RedisRouter(group="billing", consumer="worker-1")

    @router.subscriber(jobs)
    @router.subscriber(updates)
    async def receive(event: OrderPlaced, message: RedisMessage) -> None:
        deliveries.put_nowait(
            (event.order_id, message.headers["event_type"], message.headers["event_id"])
        )

    receiver = RedisApp(redis_url)
    receiver.include_router(router)
    broker = receiver.create_broker()
    consumer = FastStream(broker)
    sender = RedisApp(redis_url)

    async def verify() -> None:
        url = make_url(postgres_dsn).set(drivername="postgresql+asyncpg")
        engine = create_async_engine(url)
        sessions = async_sessionmaker(engine)
        relay = outbox.create_relay(engine, target=sender)
        redis = Redis.from_url(redis_url)  # pyright: ignore[reportUnknownMemberType]

        try:
            async with engine.begin() as connection:
                await connection.run_sync(metadata.create_all)
            # A string at the list key makes the first RPUSH fail on the server.
            await redis.set(jobs.destination, "wrong type")
            async with sessions.begin() as session:
                writer = outbox.writer(session)
                event = OrderPlaced(order_id="ORD-42")
                with pytest.raises(ValueError, match="requires a Redis list or stream"):
                    await writer.publish(transient, event)
                list_row = await writer.publish(jobs, event)
                await writer.publish(updates, event)

            async with timeout(22), consumer, relay:
                retry_pending = select(table.c.id).where(
                    table.c.id == list_row,
                    table.c.deliveries_count >= 1,
                    table.c.acquired_token.is_(None),
                )
                while True:
                    async with sessions() as session:
                        if await session.scalar(retry_pending) is not None:
                            break
                    await sleep(0.1)
                await redis.delete(jobs.destination)

                first = await deliveries.get()
                second = await deliveries.get()
                assert {first[:2], second[:2]} == {
                    ("ORD-42", "orders.jobs"),
                    ("ORD-42", "orders.updates"),
                }
                assert first[2] and second[2] and first[2] != second[2]

                while True:
                    async with sessions() as session:
                        if await session.scalar(select(table.c.id).limit(1)) is None:
                            break
                    await sleep(0.1)
        finally:
            try:
                await redis.delete(jobs.destination, updates.destination)
                await redis.aclose()
                async with engine.begin() as connection:
                    await connection.run_sync(metadata.drop_all)
            finally:
                await engine.dispose()

    run(verify())
