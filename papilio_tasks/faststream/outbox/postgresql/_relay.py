from __future__ import annotations

from contextlib import AsyncExitStack
from typing import TYPE_CHECKING

from faststream_outbox.annotations import OutboxMessage

from ._native import OutboxBroker
from ._writer import EVENT_NAME_HEADER, EXCHANGE_HEADER, ROUTING_KEY_HEADER

if TYPE_CHECKING:
    from sqlalchemy import Table
    from sqlalchemy.ext.asyncio import AsyncEngine

    from ...brokers.rabbit import RabbitApp, RabbitProducer
    from ._native import RetryStrategyProto


async def _encoded_body(message: OutboxMessage) -> bytes:
    return message.raw_message.payload


class RabbitRelay(OutboxBroker):
    """Start the publisher before polling and drain the relay before closing it."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        table: Table,
        dlq_table: Table | None,
        queue: str,
        target: RabbitApp,
        fetch_batch_size: int,
        max_workers: int,
        retry_strategy: RetryStrategyProto | None,
    ) -> None:
        super().__init__(engine, outbox_table=table, dlq_table=dlq_table)
        self._target = target
        self._resources = AsyncExitStack()
        self._target_producer: RabbitProducer | None = None
        registration = self.subscriber(
            queue,
            fetch_batch_size=fetch_batch_size,
            max_workers=max_workers,
            retry_strategy=retry_strategy,
            decoder=_encoded_body,
        )
        registration(self._forward)

    async def start(self) -> None:
        if self.running:
            return

        async with AsyncExitStack() as startup:
            self._target_producer = await startup.enter_async_context(
                self._target.producer()
            )
            startup.callback(setattr, self, "_target_producer", None)
            startup.push_async_callback(super().stop)
            await super().start()
            self._resources = startup.pop_all()

    async def stop(self, *_args: object, **_kwargs: object) -> None:
        await self._resources.aclose()

    async def _forward(self, payload: bytes, message: OutboxMessage) -> None:
        producer = self._target_producer
        if producer is None:
            raise RuntimeError("The outbox relay has no running producer.")
        headers = message.headers
        await producer.publish_encoded(
            payload,
            exchange=headers[EXCHANGE_HEADER],
            routing_key=headers[ROUTING_KEY_HEADER],
            event_id=headers["correlation_id"],
            event_name=headers[EVENT_NAME_HEADER],
            content_type=message.content_type,
            correlation_id=message.correlation_id,
        )
