from asyncio import Event, TaskGroup, run, sleep, timeout
from contextlib import AsyncExitStack
from os import environ
from time import monotonic
from typing import assert_type
from uuid import uuid4

import asyncpg
import pytest
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask
from taskiq_postgresql.exceptions import SchemaNotReadyError

from papilio_tasks.taskiq.brokers.postgresql import (
    PostgreSQLApp,
    PostgresqlBroker,
    PostgreSQLRouter,
)


async def _consume(broker: PostgresqlBroker, count: int) -> None:
    receiver = Receiver(broker, run_startup=False, max_tasks_to_execute=count)
    await receiver.listen(Event())


@pytest.fixture
def dsn() -> str:
    dsn = environ.get("PAPILIO_TEST_POSTGRESQL_DSN")
    if dsn is None:
        pytest.skip(
            "Set PAPILIO_TEST_POSTGRESQL_DSN to run PostgreSQL integration tests."
        )
    return dsn


def test_postgresql_routes_and_claims_pending_rows_across_workers(dsn: str) -> None:
    name = f"papilio_{uuid4().hex[:16]}"
    default, billing, priority = (
        f"{name}_default",
        f"{name}_billing",
        f"{name}_priority",
    )
    received: list[tuple[str, int, float]] = []

    def factory(channel: str) -> PostgresqlBroker:
        return PostgresqlBroker(
            dsn,
            channel_name=channel,
            table_name=name,
            run_migrations=True,
            poll_interval=0.1,
            query_timeout=3,
            connection_kwargs={"server_settings": {"application_name": name}},
            pool_kwargs={"min_size": 0, "max_size": 2},
        )

    app = PostgreSQLApp(channel=default, broker_factory=factory)
    reports = PostgreSQLRouter()
    invoices = PostgreSQLRouter(channel=billing)

    @reports.task
    async def report(value: int) -> int:
        received.append((default, value, monotonic()))
        return value

    @invoices.task
    async def invoice(value: int) -> None:
        received.append((billing, value, monotonic()))

    @invoices.task(channel=priority)
    async def retry(value: int) -> None:
        received.append((priority, value, monotonic()))

    app.include_router(reports)
    app.include_router(invoices)

    async def verify() -> None:
        async with timeout(15), AsyncExitStack() as stack:
            admin = await asyncpg.connect(dsn)
            stack.push_async_callback(admin.close)
            async with app.producer() as producer:
                job = await producer.send(report, value=1)
                assert_type(job, AsyncTaskiqTask[int])
                async with TaskGroup() as publications:
                    for value in (2, 3, 4):
                        publications.create_task(producer.send(report, value=value))
                    publications.create_task(producer.send(invoice, value=5))
                sent_at = monotonic()
                await producer.kicker(retry).with_labels(delay=1.2).kiq(value=6)
                counts = await admin.fetchval(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
                    name,
                )
                assert 6 <= counts <= 9

            queued = await admin.fetchval(f"SELECT count(*) FROM {name}")
            assert queued == 6

            workers = (
                (app.worker(), 2),
                (app.worker(), 2),
                (app.worker(channel=billing), 1),
                (app.worker(channel=priority), 1),
            )
            for worker, _count in workers:
                worker.is_worker_process = True
                await stack.enter_async_context(worker)
            async with TaskGroup() as listeners:
                for worker, count in workers:
                    listeners.create_task(_consume(worker, count))

            assert sorted((channel, value) for channel, value, _ in received) == sorted(
                [(default, n) for n in (1, 2, 3, 4)] + [(billing, 5), (priority, 6)]
            )
            [delivered] = [at for channel, _, at in received if channel == priority]
            assert delivered >= sent_at + 1.2
            remaining = await admin.fetchval(f"SELECT count(*) FROM {name}")
            assert remaining == 0

    run(verify())


def test_postgresql_closes_opened_channels_when_schema_startup_fails(dsn: str) -> None:
    name = f"papilio_{uuid4().hex[:16]}"
    ready = f"{name}_ready"
    missing = f"{name}_missing"

    def factory(channel: str) -> PostgresqlBroker:
        return PostgresqlBroker(
            dsn,
            channel_name=channel,
            table_name=channel,
            run_migrations=channel == ready,
            connection_kwargs={"server_settings": {"application_name": name}},
        )

    app = PostgreSQLApp(channel=ready, broker_factory=factory)
    tasks = PostgreSQLRouter()

    @tasks.task
    async def existing() -> None:
        pass

    @tasks.task(channel=missing)
    async def awaiting_schema() -> None:
        pass

    app.include_router(tasks)

    async def verify() -> None:
        with pytest.raises(SchemaNotReadyError, match=missing):
            async with app.producer():
                pytest.fail("A producer must require the schema for every channel.")

        admin = await asyncpg.connect(dsn)
        try:
            async with timeout(3):
                while await admin.fetchval(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
                    name,
                ):
                    await sleep(0.01)
        finally:
            await admin.close()

    run(verify())
