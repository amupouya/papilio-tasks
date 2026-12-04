from asyncio import TaskGroup, create_task, gather, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from datetime import UTC, datetime, timedelta
from os import environ
from uuid import uuid4

import asyncpg
import pytest
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.exceptions import ScheduledTaskCancelledError
from taskiq.receiver import Receiver
from taskiq_pg.asyncpg import AsyncpgScheduleSource as NativeSource

from papilio_tasks.taskiq.brokers.postgresql import (
    PostgreSQLApp,
    PostgresqlBroker,
    PostgreSQLRouter,
)
from papilio_tasks.taskiq.schedulers import At, ScheduleConflictError, Scheduler
from papilio_tasks.taskiq.schedulers.sources.postgresql import AsyncpgScheduleSource


@pytest.fixture
def dsn() -> str:
    url = environ.get("PAPILIO_TEST_POSTGRESQL_DSN")
    if url is None:
        pytest.skip(
            "Set PAPILIO_TEST_POSTGRESQL_DSN to run PostgreSQL integration tests."
        )
    return url


def test_postgresql_schedule_survives_restart_and_dispatches_through_worker(
    dsn: str,
) -> None:
    name = f"papilio_{uuid4().hex[:16]}"
    table = f"{name}.schedules"
    queue = f"{name}_jobs"
    billing = PostgreSQLRouter()
    received: list[int] = []

    @billing.task
    async def invoice(value: int) -> None:
        received.append(value)

    def factory(channel: str) -> PostgresqlBroker:
        return PostgresqlBroker(
            dsn,
            table_name=queue,
            channel_name=channel,
            pool_kwargs={"min_size": 0, "max_size": 2},
            poll_interval=0.1,
            run_migrations=True,
        )

    app = PostgreSQLApp(channel=queue, broker_factory=factory)
    app.include_router(billing)
    source = AsyncpgScheduleSource(
        dsn, table, server_settings={"application_name": name}
    )
    scheduler = Scheduler(app.worker(), sources=[source])

    async def verify() -> None:
        async with timeout(15), AsyncExitStack() as stack:
            admin = await asyncpg.connect(dsn)
            stack.push_async_callback(admin.close)
            await admin.execute(f"CREATE SCHEMA {name}")
            stack.push_async_callback(admin.execute, f"DROP SCHEMA {name} CASCADE")
            stack.push_async_callback(admin.execute, f"DROP TABLE IF EXISTS {queue}")

            shared = await stack.enter_async_context(
                asyncpg.create_pool(dsn, min_size=0, max_size=2)
            )
            borrowed = AsyncpgScheduleSource(table_name=table, pool=shared)
            try:
                # The scheduler and a writer can start before the table exists.
                async with TaskGroup() as startup:
                    startup.create_task(source.startup())
                    startup.create_task(borrowed.startup())
                assert await source.get_schedules() == []
            finally:
                await source.shutdown()
                await borrowed.shutdown()
            assert await shared.fetchval("SELECT 1") == 1

            writer = NativeSource(dsn, table, min_size=0, max_size=2)
            await writer.startup()
            try:
                due = datetime.now(UTC) - timedelta(seconds=1)
                schedule_id = str(uuid4())
                created = await scheduler.schedule(
                    writer, invoice, At(due, schedule_id=schedule_id), 41
                )
                created.task.task_id = "invoice-delivery"
                await writer.add_schedule(created.task)
                cancelled = await scheduler.schedule(writer, invoice, At(due), 99)
                await cancelled.unschedule()
            finally:
                await writer.shutdown()

            await borrowed.startup()
            try:
                [previous] = await borrowed.get_schedules()
                assert previous.task_id == "invoice-delivery"
                assert previous.schedule_id == schedule_id
                editor = await scheduler.get_schedule(borrowed, schedule_id)
                other = await scheduler.get_schedule(borrowed, schedule_id)
                assert editor is not None and other is not None
                results = await gather(
                    editor.pause(), other.pause(), return_exceptions=True
                )
                assert results.count(None) == 1
                assert (
                    sum(isinstance(result, ScheduleConflictError) for result in results)
                    == 1
                )
                assert await borrowed.get_schedules() == []
                with pytest.raises(ScheduledTaskCancelledError):
                    await borrowed.pre_send(previous)

                native_reader = NativeSource(table_name=table, pool=shared)
                [parked] = await native_reader.get_schedules()
                assert parked.time == datetime.max.replace(tzinfo=UTC)
                assert parked.schedule_id == schedule_id

                current = await scheduler.get_schedule(borrowed, schedule_id)
                assert current is not None and current.status == "paused"
                assert current.trigger == At(due)
                await current.reschedule(At(due - timedelta(seconds=1)))
                assert current.status == "paused"
                assert current.trigger == At(due - timedelta(seconds=1))
                await borrowed.post_send(previous)
                await current.resume()

                replacement = await scheduler.schedule(
                    borrowed, invoice, At(due, schedule_id=schedule_id), 42
                )
                with pytest.raises(ScheduleConflictError):
                    await current.unschedule()
                await borrowed.post_send(current.task)
                [active] = await borrowed.get_schedules()
                assert active == replacement.task
                assert active.args == [42]
            finally:
                await borrowed.shutdown()

            worker = app.worker()
            worker.is_worker_process = True
            await stack.enter_async_context(worker)
            args = SchedulerArgs(scheduler, [], configure_logging=False)
            runtime = create_task(run_scheduler(args))
            try:
                receiver = Receiver(worker)
                async with aclosing(worker.listen()) as deliveries:
                    await receiver.callback(await anext(deliveries), raise_err=True)
                assert received == [42]
                while await source.get_schedules():
                    await sleep(0.01)
            finally:
                runtime.cancel()
                await runtime

            assert await borrowed.get_schedules() == []
            while await admin.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
                name,
            ):
                await sleep(0.01)

    run(verify())


def test_postgresql_schedule_source_closes_its_pool_after_startup_failure(
    dsn: str,
) -> None:
    async def verify() -> None:
        name = f"papilio_missing_{uuid4().hex[:16]}"
        source = AsyncpgScheduleSource(
            dsn, f"{name}.schedules", server_settings={"application_name": name}
        )
        async with timeout(5), AsyncExitStack() as stack:
            admin = await asyncpg.connect(dsn)
            stack.push_async_callback(admin.close)
            with pytest.raises(asyncpg.InvalidSchemaNameError):
                await source.startup()
            while await admin.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
                name,
            ):
                await sleep(0.01)

    run(verify())
