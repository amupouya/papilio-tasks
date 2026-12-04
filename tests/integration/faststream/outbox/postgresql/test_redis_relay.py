from asyncio import Queue, run, sleep, timeout
from uuid import uuid4

import pytest
from faststream.redis import RedisMessage
from pydantic import BaseModel
from redis.asyncio import Redis
from sqlalchemy import MetaData, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from papilio_tasks.faststream.brokers.redis_list import (
    RedisListApp,
    RedisListEvent,
    RedisListRouter,
)
from papilio_tasks.faststream.brokers.redis_pubsub import RedisPubSubEvent
from papilio_tasks.faststream.brokers.redis_stream import (
    RedisStreamApp,
    RedisStreamEvent,
    RedisStreamRouter,
)
from papilio_tasks.faststream.outbox.postgresql import PostgresOutbox, make_outbox_table


class OrderPlaced(BaseModel):
    order_id: str


def test_redis_outbox_retries_a_failed_enqueue_and_confirms_list_and_stream(
    postgres_dsn: str, redis_url: str
) -> None:
    suffix = uuid4().hex[:12]
    metadata = MetaData()
    table = make_outbox_table(metadata, table_name=f"outbox_{suffix}")
    list_outbox = PostgresOutbox(table=table, queue="redis-list")
    stream_outbox = PostgresOutbox(table=table, queue="redis-stream")
    jobs = RedisListEvent(
        OrderPlaced, name="orders.jobs", list=f"papilio:jobs:{suffix}"
    )
    updates = RedisStreamEvent(
        OrderPlaced, name="orders.updates", stream=f"papilio:updates:{suffix}"
    )
    transient = RedisPubSubEvent(
        OrderPlaced, name="orders.notice", channel=f"papilio:notice:{suffix}"
    )
    deliveries: Queue[tuple[str, str, str]] = Queue()
    list_router = RedisListRouter()
    stream_router = RedisStreamRouter(group="billing", consumer="worker-1")

    @list_router.subscriber(jobs)
    @stream_router.subscriber(updates)
    async def receive(event: OrderPlaced, message: RedisMessage) -> None:
        deliveries.put_nowait(
            (event.order_id, message.headers["event_type"], message.headers["event_id"])
        )

    lists = RedisListApp(redis_url)
    lists.include_router(list_router)
    streams = RedisStreamApp(redis_url)
    streams.include_router(stream_router)

    async def verify() -> None:
        url = make_url(postgres_dsn).set(drivername="postgresql+asyncpg")
        engine = create_async_engine(url)
        sessions = async_sessionmaker(engine)
        list_relay = list_outbox.create_relay(engine, target=lists)
        stream_relay = stream_outbox.create_relay(engine, target=streams)
        redis = Redis.from_url(redis_url)  # pyright: ignore[reportUnknownMemberType]

        try:
            async with engine.begin() as connection:
                await connection.run_sync(metadata.create_all)
            # A string at the list key makes the first RPUSH fail on the server.
            await redis.set(jobs.list, "wrong type")
            async with sessions.begin() as session:
                list_writer = list_outbox.writer(session)
                stream_writer = stream_outbox.writer(session)
                event = OrderPlaced(order_id="ORD-42")
                with pytest.raises(ValueError, match="requires a Redis list or stream"):
                    await list_writer.publish(transient, event)
                list_row = await list_writer.publish(jobs, event)
                await stream_writer.publish(updates, event)

            async with timeout(22), lists, streams, list_relay, stream_relay:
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
                await redis.delete(jobs.list)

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
                await redis.delete(jobs.list, updates.stream)
                await redis.aclose()
                async with engine.begin() as connection:
                    await connection.run_sync(metadata.drop_all)
            finally:
                await engine.dispose()

    run(verify())
