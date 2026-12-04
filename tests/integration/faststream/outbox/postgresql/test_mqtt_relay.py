from asyncio import Queue, run, sleep, timeout
from uuid import uuid4

import pytest
from faststream import FastStream
from faststream.mqtt import MQTTMessage
from pydantic import BaseModel
from sqlalchemy import MetaData, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from zmqtt import MQTTPublishError

from papilio_tasks.faststream.brokers.mqtt import MQTTApp, MQTTEvent, MQTTRouter, QoS
from papilio_tasks.faststream.outbox.postgresql import PostgresOutbox, make_outbox_table


class Reading(BaseModel):
    value: int


def test_mqtt_outbox_waits_for_a_successful_puback(
    postgres_dsn: str, mqtt_url: str
) -> None:
    suffix = uuid4().hex[:12]
    metadata = MetaData()
    table = make_outbox_table(metadata, table_name=f"outbox_{suffix}")
    outbox = PostgresOutbox(table=table, queue="mqtt-events")
    topic = f"papilio/allowed/{suffix}/reading"
    reading = MQTTEvent(
        Reading, name="reading.recorded", topic=topic, qos=QoS.AT_LEAST_ONCE
    )
    rejected = MQTTEvent(
        Reading,
        name="reading.rejected",
        topic=f"papilio/denied/{suffix}",
        qos=QoS.AT_LEAST_ONCE,
    )
    transient = MQTTEvent(Reading, name="reading.transient", topic=topic)
    deliveries: Queue[tuple[int, str, str, str | None]] = Queue()
    router = MQTTRouter()

    @router.subscriber(reading)
    async def receive(event: Reading, message: MQTTMessage) -> None:
        deliveries.put_nowait(
            (
                event.value,
                message.headers["event_type"],
                message.headers["event_id"],
                message.content_type,
            )
        )

    receiver = MQTTApp(mqtt_url)
    receiver.include_router(router)
    broker = receiver.create_broker()
    consumer = FastStream(broker)
    sender = MQTTApp(mqtt_url)

    async def verify() -> None:
        url = make_url(postgres_dsn).set(drivername="postgresql+asyncpg")
        engine = create_async_engine(url)
        sessions = async_sessionmaker(engine)
        relay = outbox.create_relay(engine, target=sender)

        try:
            async with engine.begin() as connection:
                await connection.run_sync(metadata.create_all)
            payload = Reading(value=42)
            async with sender.producer() as producer:
                with pytest.raises(MQTTPublishError):
                    await producer.publish(rejected, payload)

            async with sessions.begin() as session:
                writer = outbox.writer(session)
                with pytest.raises(ValueError, match="requires QoS 1"):
                    await writer.publish(transient, payload)
                rejected_row = await writer.publish(rejected, payload)
                accepted_row = await writer.publish(reading, payload)

            async with timeout(18), consumer, relay:
                value, name, event_id, content_type = await deliveries.get()
                assert (value, name, content_type) == (
                    42,
                    "reading.recorded",
                    "application/json",
                )
                assert event_id
                accepted = select(table.c.id).where(table.c.id == accepted_row)
                retry_pending = select(table.c.id).where(
                    table.c.id == rejected_row,
                    table.c.deliveries_count >= 1,
                    table.c.acquired_token.is_(None),
                )
                while True:
                    async with sessions() as session:
                        if (
                            await session.scalar(accepted) is None
                            and await session.scalar(retry_pending) == rejected_row
                        ):
                            break
                    await sleep(0.1)
        finally:
            try:
                async with engine.begin() as connection:
                    await connection.run_sync(metadata.drop_all)
            finally:
                await engine.dispose()

    run(verify())
