from asyncio import Event, TaskGroup, create_task, gather, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from os import environ
from time import monotonic
from typing import assert_type
from uuid import uuid4

import asyncpg
import pytest
from taskiq import TaskiqMessage
from taskiq.acks import AckableMessage
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask
from taskiq_postgresql.exceptions import SchemaNotReadyError

from papilio_tasks.taskiq import Cron, Interval, Retry, TaskOptions
from papilio_tasks.taskiq.brokers.postgresql import (
    PostgreSQLApp,
    PostgresqlBroker,
    PostgreSQLRouter,
)
from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler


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


def test_postgresql_keeps_task_options_on_manual_retry_and_channel_schedulers(
    dsn: str,
) -> None:
    table = f"papilio_{uuid4().hex[:16]}"
    billing, priority = f"{table}_billing", f"{table}_priority"
    router = PostgreSQLRouter(channel=billing)
    daily: TaskOptions = {
        "name": "billing.close_day",
        "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
        "retry": Retry(1, on=(TimeoutError,)),
        "labels": {"feature": "billing", "level": 2},
    }
    attempts: list[float] = []
    refreshed: list[bool] = []

    @router.task(**daily)
    async def close_day() -> str:
        attempts.append(monotonic())
        if len(attempts) == 1:
            raise TimeoutError("Billing is temporarily unavailable")
        return "closed"

    @router.task(
        name="billing.refresh", channel=priority, schedule=Interval(300), retry=False
    )
    async def refresh() -> None:
        refreshed.append(True)

    def factory(channel: str) -> PostgresqlBroker:
        return PostgresqlBroker(
            dsn,
            table_name=table,
            channel_name=channel,
            run_migrations=True,
            poll_interval=0.1,
            query_timeout=3,
            pool_kwargs={"min_size": 0, "max_size": 2},
        )

    app = PostgreSQLApp(channel=billing, broker_factory=factory)
    app.include_router(router)
    backend = InmemoryResultBackend[str]()
    worker = app.worker().with_result_backend(backend)
    worker.with_middlewares(SmartRetryMiddleware(default_delay=1))
    priority_worker = app.worker(channel=priority)

    async def execute(receiver: Receiver, delivery: AckableMessage) -> TaskiqMessage:
        message = receiver.broker.formatter.loads(delivery.data)
        message.parse_labels()
        await receiver.callback(delivery, raise_err=True)
        return message

    async def verify() -> None:
        async with timeout(20), AsyncExitStack() as stack:
            admin = await asyncpg.connect(dsn)
            stack.push_async_callback(admin.close)
            stack.push_async_callback(admin.execute, f"DROP TABLE IF EXISTS {table}")
            for broker in (worker, priority_worker):
                broker.is_worker_process = True
                await stack.enter_async_context(broker)
            billing_deliveries = await stack.enter_async_context(
                aclosing(worker.listen())
            )
            priority_deliveries = await stack.enter_async_context(
                aclosing(priority_worker.listen())
            )
            receiver = Receiver(worker, max_async_tasks=4)
            priority_receiver = Receiver(priority_worker, max_async_tasks=4)

            async with app.producer() as producer:
                sent = await producer.send(close_day)
                assert_type(sent, AsyncTaskiqTask[str])

            for attempt in (0, 1):
                delivery = await anext(billing_deliveries)
                message = await execute(receiver, delivery)
                assert message.task_id == sent.task_id
                assert message.task_name == "billing.close_day"
                assert message.labels["feature"] == "billing"
                assert message.labels["level"] == 2
                assert message.labels["max_retries"] == 2
                assert message.labels.get("_retries", 0) == attempt
                assert {"schedule", "schedule_id", "types_of_exceptions"}.isdisjoint(
                    message.labels
                )
            result = await backend.get_result(sent.task_id)
            assert result.raise_for_error().return_value == "closed"
            assert attempts[1] >= attempts[0] + 1

            schedulers = (
                Scheduler(app.worker()),
                Scheduler(app.worker(channel=priority)),
            )
            runtimes = [
                create_task(
                    run_scheduler(SchedulerArgs(scheduler, [], configure_logging=False))
                )
                for scheduler in schedulers
            ]
            try:
                async with TaskGroup() as deliveries:
                    cron = deliveries.create_task(anext(billing_deliveries))
                    interval = deliveries.create_task(anext(priority_deliveries))
                scheduled = await execute(receiver, cron.result())
                assert scheduled.task_name == "billing.close_day"
                assert scheduled.labels["schedule_id"] == "daily"
                assert scheduled.labels["feature"] == "billing"
                recurring = await execute(priority_receiver, interval.result())
                assert recurring.task_name == "billing.refresh"
                assert recurring.labels["schedule_id"]
                assert recurring.labels["retry_on_error"] is False
            finally:
                for runtime in runtimes:
                    runtime.cancel()
                await gather(*runtimes)

        assert len(attempts) == 3
        assert refreshed == [True]

    run(verify())
