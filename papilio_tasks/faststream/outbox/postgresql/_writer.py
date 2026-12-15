from __future__ import annotations

from collections.abc import Iterable
from itertools import islice
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

    from ..._events import Event, Payload
    from ._native import OutboxBroker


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

    async def publish(self, event: Event[Payload], payload: Payload, /) -> int:
        """Insert a row in the caller's transaction and return its row ID."""
        headers = event.outbox_headers()
        row_id = await self._broker.publish(
            payload, queue=self._queue, session=self._session, headers=headers
        )
        if row_id is None:
            raise RuntimeError("The outbox did not insert the event.")
        return row_id

    async def publish_many(
        self, event: Event[Payload], payloads: Iterable[Payload], /
    ) -> None:
        """Write bounded batches for one destination in the caller's transaction."""
        remaining = iter(payloads)
        headers = event.outbox_headers()
        while True:
            chunk_items = islice(remaining, self._batch_size)
            batch = tuple(chunk_items)
            if not batch:
                break
            await self._broker.publish_batch(
                *batch,
                queue=self._queue,
                session=self._session,
                headers=headers,
            )
