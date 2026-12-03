from asyncio import TaskGroup, run, timeout
from functools import partial
from os import environ
from typing import Literal, assert_type
from uuid import uuid4

import pytest
from pydantic import BaseModel
from taskiq import TaskiqResult
from taskiq.exceptions import ResultGetError
from taskiq_ydb import YdbResultBackend as NativeBackend
from ydb.issues import SchemeError

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryBroker
from papilio_tasks.taskiq.results.reader import open_results
from papilio_tasks.taskiq.results.ydb import (
    DriverConfig,
    PrimitiveType,
    YdbResultBackend,
)


class Invoice(BaseModel):
    number: int


@pytest.fixture
def driver_config() -> DriverConfig:
    endpoint = environ.get("PAPILIO_TEST_YDB_ENDPOINT")
    if endpoint is None:
        pytest.skip("Set PAPILIO_TEST_YDB_ENDPOINT to run YDB integration tests.")
    return DriverConfig(endpoint, environ.get("PAPILIO_TEST_YDB_DATABASE", "/local"))


@pytest.mark.parametrize("key_type", (PrimitiveType.UUID, PrimitiveType.Utf8))
def test_ydb_reads_retained_native_results_with_a_one_session_pool(
    driver_config: DriverConfig,
    key_type: Literal[PrimitiveType.UUID, PrimitiveType.Utf8],
) -> None:
    table = f"papilio_results_{uuid4().hex[:16]}"
    backend = partial(
        YdbResultBackend[object],
        driver_config,
        table_name=table,
        table_primary_key_type=key_type,
        pool_size=1,
        connection_timeout=10,
    )
    native_backend = partial(
        NativeBackend[object],
        driver_config,
        table_name=table,
        table_primary_key_type=key_type,
        pool_size=2,
        connection_timeout=10,
    )

    def task_id() -> str:
        value = uuid4().hex
        return value if key_type == PrimitiveType.UUID else f"billing:{value}"

    def broker_factory() -> InMemoryBroker:
        broker = InMemoryBroker(await_inplace=True)
        return broker.with_result_backend(backend())

    async def invoice(number: int) -> Invoice:
        if number < 0:
            raise ValueError("Invalid invoice")
        return Invoice(number=number)

    app = InMemoryApp(broker_factory=broker_factory)
    app.include_tasks(invoice)

    async def verify() -> None:
        async with timeout(25):
            legacy_id = task_id()
            native = native_backend()
            await native.startup()
            try:
                legacy: TaskiqResult[object] = TaskiqResult(
                    is_err=False, return_value=7, execution_time=0.1
                )
                await native.set_result(legacy_id, legacy)
            finally:
                await native.shutdown()

            async with app.run() as runner:
                handle = runner.task(invoice)
                async with TaskGroup() as deliveries:
                    accepted = deliveries.create_task(
                        handle.kicker().with_task_id(task_id()).kiq(number=42)
                    )
                    rejected = deliveries.create_task(
                        handle.kicker().with_task_id(task_id()).kiq(number=-1)
                    )
                success_id = accepted.result().task_id
                failure_id = rejected.result().task_id

            async with open_results(lambda: backend(declare=False)) as reader:
                old = reader.task(legacy_id, return_type=int)
                legacy_result = await old.get_result()
                assert_type(legacy_result, TaskiqResult[int])
                assert legacy_result.return_value == 7

                successful = reader.task(success_id, return_type=Invoice)
                result = await successful.wait_result(timeout=2)
                assert result.return_value == Invoice(number=42)
                assert (
                    await successful.get_result()
                ).return_value == result.return_value

                failed = reader.task(failure_id)
                error = await failed.get_result()
                with pytest.raises(ValueError, match="Invalid invoice"):
                    error.raise_for_error()

                missing = reader.task(task_id())
                assert not await missing.is_ready()
                with pytest.raises(ResultGetError):
                    await missing.get_result()

            async with open_results(native_backend) as reader:
                current = await reader.task(success_id).get_result()
                assert current.return_value == Invoice(number=42)

    run(verify())


def test_ydb_can_reuse_backend_after_failed_startup(
    driver_config: DriverConfig,
) -> None:
    table = f"papilio_results_{uuid4().hex[:16]}"
    backend = YdbResultBackend[object](
        driver_config,
        table_name=table,
        declare=False,
        pool_size=1,
        connection_timeout=10,
    )

    async def verify() -> None:
        async with timeout(25):
            with pytest.raises(SchemeError):
                await backend.startup()
            with pytest.raises(RuntimeError, match="active startup"):
                await backend.is_result_ready(str(uuid4()))

            async def declare() -> None:
                creator = YdbResultBackend[object](
                    driver_config, table_name=table, pool_size=1, connection_timeout=10
                )
                async with open_results(lambda: creator):
                    pass

            async with TaskGroup() as creators:
                creators.create_task(declare())
                creators.create_task(declare())

            async with open_results(lambda: backend) as reader:
                assert not await reader.task(str(uuid4())).is_ready()

    run(verify())
