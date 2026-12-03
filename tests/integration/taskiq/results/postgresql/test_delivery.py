from asyncio import run, timeout
from contextlib import AsyncExitStack
from os import environ
from typing import assert_type, cast
from uuid import uuid4

import asyncpg
import pytest
from pydantic import BaseModel
from taskiq import TaskiqDepends, TaskiqResult
from taskiq.depends.progress_tracker import ProgressTracker, TaskState  # pyright: ignore[reportMissingTypeStubs]
from taskiq.exceptions import ResultGetError
from taskiq.serializers.pickle import PickleSerializer
from taskiq_postgresql import PostgresqlResultBackend as NativeBackend
from taskiq_postgresql.exceptions import SchemaNotReadyError

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryBroker
from papilio_tasks.taskiq.results.postgresql import PostgresqlResultBackend
from papilio_tasks.taskiq.results.reader import open_results

_progress = cast(ProgressTracker[int], TaskiqDepends())


class Invoice(BaseModel):
    number: int


@pytest.fixture
def dsn() -> str:
    dsn = environ.get("PAPILIO_TEST_POSTGRESQL_DSN")
    if dsn is None:
        pytest.skip(
            "Set PAPILIO_TEST_POSTGRESQL_DSN to run PostgreSQL integration tests."
        )
    return dsn


def test_postgresql_preserves_legacy_rows_and_reads_worker_results(dsn: str) -> None:
    table = f"papilio_results_{uuid4().hex[:16]}"
    old_id = uuid4()

    def writer() -> PostgresqlResultBackend[object]:
        return PostgresqlResultBackend(dsn, table_name=table, run_migrations=True)

    def native_reader() -> NativeBackend[object]:
        return NativeBackend(dsn, table_name=table, min_size=0, max_size=2)

    def broker_factory() -> InMemoryBroker:
        broker = InMemoryBroker(await_inplace=True)
        return broker.with_result_backend(writer())

    async def invoice(
        number: int, tracker: ProgressTracker[int] = _progress
    ) -> Invoice:
        await tracker.set_progress(TaskState.STARTED, number)
        if number < 0:
            raise ValueError("Invalid invoice")
        return Invoice(number=number)

    app = InMemoryApp(broker_factory=broker_factory)
    app.include_tasks(invoice)

    async def verify() -> None:
        async with timeout(12), AsyncExitStack() as stack:
            admin = await asyncpg.connect(dsn)
            stack.push_async_callback(admin.close)
            # The taskiq-postgresql 0.4.0 table predated progress reports.
            await admin.execute(
                f"CREATE TABLE {table} (task_id UUID PRIMARY KEY, result BYTEA NOT NULL, "
                "created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW())"
            )
            stack.push_async_callback(admin.execute, f"DROP TABLE {table}")
            await admin.execute(
                f"CREATE INDEX {table}_task_id_idx ON {table} USING HASH (task_id)"
            )
            legacy: TaskiqResult[int] = TaskiqResult(
                is_err=False, return_value=7, execution_time=0.1
            )
            payload = PickleSerializer().dumpb(legacy)
            await admin.execute(
                f"INSERT INTO {table} (task_id, result) VALUES ($1, $2)",
                old_id,
                payload,
            )

            async with app.run() as runner:
                invoice_task = runner.task(invoice)
                successful = await invoice_task.kiq(number=42)
                failed = await invoice_task.kiq(number=-1)

            def consuming_reader() -> PostgresqlResultBackend[object]:
                return PostgresqlResultBackend(
                    dsn, table_name=table, keep_results=False
                )

            async with open_results(native_reader) as reader:
                task = reader.task(successful.task_id, return_type=Invoice)
                result = await task.wait_result(timeout=2)
                assert result.return_value == Invoice(number=42)
                stored = reader.task(failed.task_id)
                error = await stored.get_result()
                with pytest.raises(ValueError, match="Invalid invoice"):
                    error.raise_for_error()
                progress = await task.get_progress()
                assert progress is not None and progress.meta == 42

            async with open_results(consuming_reader) as reader:
                old = reader.task(str(old_id), return_type=int)
                old_result = await old.get_result()
                assert_type(old_result, TaskiqResult[int])
                assert old_result.return_value == 7
                assert not await old.is_ready()
                with pytest.raises(ResultGetError):
                    await old.get_result()

    run(verify())


def test_postgresql_releases_its_pool_after_failed_startup(dsn: str) -> None:
    table = f"papilio_results_{uuid4().hex[:16]}"
    backend = PostgresqlResultBackend[object](
        dsn, table_name=table, server_settings={"application_name": table}
    )

    async def verify() -> None:
        async with timeout(10), AsyncExitStack() as stack:
            admin = await asyncpg.connect(dsn)
            stack.push_async_callback(admin.close)
            session_count = (
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1"
            )
            # A broker may call startup directly, without a result reader.
            with pytest.raises(SchemaNotReadyError):
                await backend.startup()
            assert await admin.fetchval(session_count, table) == 0

            migrate = PostgresqlResultBackend[object](
                dsn, table_name=table, run_migrations=True
            )
            async with open_results(lambda: migrate):
                stack.push_async_callback(admin.execute, f"DROP TABLE {table}")

            async with open_results(lambda: backend) as reader:
                missing = reader.task(str(uuid4()))
                assert not await missing.is_ready()
                assert await admin.fetchval(session_count, table) == 1
            assert await admin.fetchval(session_count, table) == 0

    run(verify())
