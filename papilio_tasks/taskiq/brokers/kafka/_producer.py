from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager
from typing import ParamSpec, TypeVar, cast

from ..._tools.publishing import TaskProducer, publication
from ._broker import AioKafkaBroker
from ._native import TASK_TOPIC_LABEL, AioKafkaKicker
from ._router import Route

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


class KafkaProducer(TaskProducer):
    """Send tasks through one Kafka producer using the app's registered topics."""

    _kicker_type = AioKafkaKicker

    def kicker(
        self, handler: Callable[_Parameters, _Result], /
    ) -> AioKafkaKicker[_Parameters, _Result]:
        """Build a native kicker with support for Kafka's per-send topic override."""
        kicker = super().kicker(handler)
        return cast("AioKafkaKicker[_Parameters, _Result]", kicker)


@asynccontextmanager
async def open_producer(
    factory: Callable[[], AioKafkaBroker], routes: Mapping[str, Route]
) -> AsyncGenerator[KafkaProducer, None]:
    publications = {
        route.handler: publication(
            route.handler, route.name, **{TASK_TOPIC_LABEL: route.topic}, **route.labels
        )
        for route in routes.values()
    }
    broker = factory()
    producer = KafkaProducer(broker, publications)
    try:
        await broker.startup()
        yield producer
    finally:
        publications.clear()
        await broker.shutdown()
