from asyncio import Queue, run, timeout
from typing import Annotated
from uuid import uuid4

import pytest
from dishka import make_async_container
from faststream import FastStream, Path
from faststream.mqtt import MQTTMessage
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.mqtt import (
    MQTTApp,
    MQTTEvent,
    MQTTProducer,
    MQTTRouter,
    QoS,
)
from papilio_tasks.faststream.brokers.mqtt.dishka import MQTTProducerProvider


class Reading(BaseModel):
    value: int


def test_mqtt_shares_delivery_across_workers_and_retains_state(mqtt_url: str) -> None:
    prefix = f"papilio/allowed/{uuid4().hex}"
    recorded = MQTTEvent(
        Reading,
        name="reading.recorded",
        topic=f"{prefix}/room/reading",
        qos=QoS.AT_LEAST_ONCE,
    )
    snapshot = MQTTEvent(
        Reading,
        name="reading.snapshot",
        topic=f"{prefix}/{{snapshot}}",
        qos=QoS.AT_LEAST_ONCE,
        retain=True,
    )
    readings = MQTTRouter(shared="readings")
    snapshots = MQTTRouter()
    values: Queue[tuple[int, str, QoS]] = Queue()
    retained: Queue[tuple[int, bool]] = Queue()

    @readings.subscriber(recorded, topic_filter=f"{prefix}/{{room}}/reading")
    async def record(
        reading: Reading, room: Annotated[str, Path()], message: MQTTMessage
    ) -> None:
        values.put_nowait((reading.value, room, message.raw_message.qos))

    @snapshots.subscriber(snapshot)
    async def load_snapshot(reading: Reading, message: MQTTMessage) -> None:
        retained.put_nowait((reading.value, message.raw_message.retain))

    first = MQTTApp(mqtt_url)
    first.include_router(readings)
    first.include_router(snapshots)
    with pytest.raises(ValueError, match="already registered for filter"):
        first.include_router(readings)
    second = MQTTApp(mqtt_url)
    second.include_router(readings)
    first_broker = first.create_broker()
    second_broker = second.create_broker()
    first_worker = FastStream(first_broker)
    second_worker = FastStream(second_broker)
    sender = MQTTApp(mqtt_url)

    async def verify() -> None:
        provider = MQTTProducerProvider(sender)
        container = make_async_container(provider)
        async with timeout(12), container:
            producer = await container.get(MQTTProducer)
            assert producer is await container.get(MQTTProducer)
            state = Reading(value=10)
            await producer.publish(snapshot, state)

            async with first_worker, second_worker:
                assert await retained.get() == (10, True)
                for value in (23, 24):
                    reading = Reading(value=value)
                    await producer.publish(recorded, reading)
                    assert await values.get() == (value, "room", QoS.AT_LEAST_ONCE)
                with pytest.raises(TimeoutError):
                    async with timeout(0.2):
                        await values.get()

    run(verify())
