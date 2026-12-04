from typing import TYPE_CHECKING

from ..._app import App
from ._native import OutboxBroker
from ._relay import Relay
from ._writer import OutboxWriter

if TYPE_CHECKING:
    from faststream import FastStream
    from sqlalchemy import Table
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

    from ._native import RetryStrategyProto
    from ._relay import RelayTarget


class PostgresOutbox:
    """Configure a writer and a relay for a PostgreSQL outbox queue."""

    def __init__(
        self,
        *,
        table: "Table",
        queue: str = "outgoing",
        batch_size: int = 250,
        dlq_table: "Table | None" = None,
    ) -> None:
        if not queue:
            raise ValueError("An outbox requires a nonempty queue name.")
        if batch_size < 1:
            raise ValueError("Outbox batch_size must be positive.")
        self._table = table
        self._queue = queue
        self._batch_size = batch_size
        self._dlq_table = dlq_table
        self._writer_broker = OutboxBroker(outbox_table=table)

    def writer(self, session: "AsyncSession | AsyncConnection") -> OutboxWriter:
        """Bind to an existing session without taking ownership of it."""
        return OutboxWriter(self._writer_broker, self._queue, session, self._batch_size)

    def create_relay(
        self,
        engine: "AsyncEngine",
        *,
        target: "RelayTarget",
        fetch_batch_size: int = 10,
        max_workers: int = 1,
        retry_strategy: "RetryStrategyProto | None" = None,
    ) -> "FastStream":
        """Build a relay that routes events by their stored destinations."""

        broker = Relay(
            engine,
            table=self._table,
            dlq_table=self._dlq_table,
            queue=self._queue,
            target=target,
            fetch_batch_size=fetch_batch_size,
            max_workers=max_workers,
            retry_strategy=retry_strategy,
        )
        return App(broker)
