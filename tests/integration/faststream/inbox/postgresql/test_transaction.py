from asyncio import gather, run, timeout
from uuid import uuid4

import pytest
from dishka import Provider, Scope, make_async_container
from sqlalchemy import Column, MetaData, String, Table, insert, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from papilio_tasks.faststream.inbox.postgresql import Inbox, make_inbox_table
from papilio_tasks.faststream.inbox.postgresql.dishka import InboxProvider


class HandlerError(Exception):
    pass


def test_inbox_claims_and_handler_writes_share_the_subscribers_transaction(
    postgres_dsn: str,
) -> None:
    suffix = uuid4().hex[:12]
    metadata = MetaData()
    table = make_inbox_table(metadata, table_name=f"inbox_{suffix}")
    effects = Table(
        f"effects_{suffix}", metadata, Column("consumer", String, primary_key=True)
    )
    existing_session = Provider(scope=Scope.REQUEST)
    existing_session.from_context(provides=AsyncSession)
    provider = InboxProvider(table)
    container = make_async_container(existing_session, provider)

    async def verify() -> None:
        url = make_url(postgres_dsn).set(drivername="postgresql+asyncpg")
        engine = create_async_engine(url)
        sessions = async_sessionmaker(engine)

        async def handle(consumer: str, *, fail: bool = False) -> bool:
            async with sessions.begin() as session:
                context = {AsyncSession: session}
                async with container(context=context) as request:
                    inbox = await request.get(Inbox)
                    if not await inbox.claim(scope=consumer, message_id="order-42"):
                        return False
                    await session.execute(insert(effects).values(consumer=consumer))
                    if fail:
                        raise HandlerError("The handler failed after writing.")
                    return True

        try:
            async with engine.begin() as connection:
                await connection.run_sync(metadata.create_all)

            async with timeout(12), container:
                with pytest.raises(HandlerError, match="handler failed"):
                    await handle("billing", fail=True)
                duplicates = await gather(handle("billing"), handle("billing"))
                assert sorted(duplicates) == [False, True]
                assert await handle("notifications")

            async with sessions() as session:
                recorded = await session.scalars(select(effects.c.consumer))
                assert sorted(recorded) == ["billing", "notifications"]
        finally:
            try:
                async with engine.begin() as connection:
                    await connection.run_sync(metadata.drop_all)
            finally:
                await engine.dispose()

    run(verify())
