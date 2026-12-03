from asyncio import TaskGroup, create_task, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from datetime import UTC, datetime, timedelta
from os import environ
from uuid import uuid4

import pytest
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq_ydb import YdbScheduleSource as NativeSource
from ydb.issues import SchemeError

from papilio_tasks.taskiq.brokers.ydb import DriverConfig, YdbApp, YdbBroker, YdbRouter
from papilio_tasks.taskiq.schedulers.composition import At, Scheduler
from papilio_tasks.taskiq.schedulers.sources.ydb import YdbScheduleSource


@pytest.fixture
def driver_config() -> DriverConfig:
    endpoint = environ.get("PAPILIO_TEST_YDB_ENDPOINT")
    if endpoint is None:
        pytest.skip("Set PAPILIO_TEST_YDB_ENDPOINT to run YDB integration tests.")
    return DriverConfig(endpoint, environ.get("PAPILIO_TEST_YDB_DATABASE", "/local"))


def test_ydb_reads_native_records_and_delivers_after_restart(
    driver_config: DriverConfig,
) -> None:
    name = f"papilio_{uuid4().hex[:16]}"
    topic = f"{name}_jobs"
    table = f"{name}_schedules"

    def factory(topics: tuple[str, ...]) -> YdbBroker:
        return YdbBroker(driver_config, topic_path=topics[0], connection_timeout=10)

    app = YdbApp(topic_path=topic, broker_factory=factory)
    billing = YdbRouter()
    received: list[int] = []

    @billing.task
    async def invoice(value: int) -> None:
        received.append(value)

    app.include_router(billing)
    broker = app.worker()
    source = YdbScheduleSource(driver_config, table_name=table, connection_timeout=10)
    scheduler = Scheduler(broker, sources=[source])

    async def verify() -> None:
        async with timeout(35):
            writer = NativeSource(
                broker, driver_config, table_name=table, connection_timeout=10
            )
            await writer.startup()
            try:
                due = datetime.now(UTC) - timedelta(seconds=1)
                trigger = At(due, schedule_id=str(uuid4()))
                await scheduler.schedule(writer, invoice, trigger, 41)
                cancelled = await scheduler.schedule(writer, invoice, At(due), 99)
                await cancelled.unschedule()

                await source.startup()
                try:
                    [previous] = await source.get_schedules()
                    assert previous.args == [41]
                    assert previous.labels["topic_path"] == topic
                    await scheduler.schedule(source, invoice, trigger, 42)
                    await source.post_send(previous)
                    [current] = await writer.get_schedules()
                    assert current.args == [42]
                    assert current.schedule_id == trigger.schedule_id
                finally:
                    await source.shutdown()
            finally:
                await writer.shutdown()

            worker = app.worker()
            worker.is_worker_process = True
            async with worker:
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

            with pytest.raises(RuntimeError, match="active startup"):
                await source.get_schedules()

    run(verify())


def test_ydb_schedule_startup_can_retry_after_table_binding_fails(
    driver_config: DriverConfig,
) -> None:
    table = f"papilio_{uuid4().hex[:16]}_schedules"

    async def verify() -> None:
        source = YdbScheduleSource(
            driver_config, table_name=table, declare=False, connection_timeout=10
        )
        async with timeout(30), AsyncExitStack() as stack:
            stack.push_async_callback(source.shutdown)
            with pytest.raises(SchemeError):
                await source.startup()
            with pytest.raises(RuntimeError, match="active startup"):
                await source.get_schedules()

            async with TaskGroup() as startup:
                for _ in range(2):
                    creator = YdbScheduleSource(
                        driver_config, table_name=table, connection_timeout=10
                    )
                    stack.push_async_callback(creator.shutdown)
                    startup.create_task(creator.startup())
            await source.startup()
            assert await source.get_schedules() == []

    run(verify())
