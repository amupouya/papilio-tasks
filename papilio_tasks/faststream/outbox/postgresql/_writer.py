from __future__ import annotations

from collections.abc import Iterable
from itertools import islice
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

    from ...brokers.rabbit._event import Payload, RabbitEvent
    from ._native import OutboxBroker

EXCHANGE_HEADER = "papilio-rabbit-exchange"
ROUTING_KEY_HEADER = "papilio-rabbit-routing-key"
EVENT_NAME_HEADER = "papilio-event-name"


class OutboxWriter:
    """Write events through a borrowed session or connection."""

    def __init__(
        self,
        broker: OutboxBroker,
        queue: str,
        session: AsyncSession | AsyncConnection,
        batch_size: int,
    ) -> None:
        self._broker = broker
        self._queue = queue
        self._session = session
        self._batch_size = batch_size

    async def publish(self, event: RabbitEvent[Payload], payload: Payload, /) -> int:
        """Insert a row in the caller's transaction and return its row ID."""
        row_id = await self._broker.publish(
            payload,
            queue=self._queue,
            session=self._session,
            headers={
                EXCHANGE_HEADER: event.exchange.name,
                ROUTING_KEY_HEADER: event.routing_key,
                EVENT_NAME_HEADER: event.name,
            },
        )
        if row_id is None:
            raise RuntimeError("The outbox did not insert the event.")
        return row_id

    async def publish_many(
        self, event: RabbitEvent[Payload], payloads: Iterable[Payload], /
    ) -> None:
        """Write bounded batches for one destination in the caller's transaction."""
        remaining = iter(payloads)
        headers = {
            EXCHANGE_HEADER: event.exchange.name,
            ROUTING_KEY_HEADER: event.routing_key,
            EVENT_NAME_HEADER: event.name,
        }
        while batch := tuple(islice(remaining, self._batch_size)):
            await self._broker.publish_batch(
                *batch,
                queue=self._queue,
                session=self._session,
                headers=headers,
            )
