from asyncio import TaskGroup, create_task, gather, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from datetime import UTC, datetime, timedelta
from os import environ
from uuid import uuid4

import pytest
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.exceptions import ScheduledTaskCancelledError
from taskiq.receiver import Receiver
from taskiq_ydb import YdbScheduleSource as NativeSource
from ydb.issues import SchemeError

from papilio_tasks.taskiq.brokers.ydb import DriverConfig, YdbApp, YdbBroker, YdbRouter
from papilio_tasks.taskiq.schedulers import At, Cron, ScheduleConflictError, Scheduler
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
    broker = app.create_broker()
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
                schedule_id = str(uuid4())
                trigger = At(due, schedule_id=schedule_id)
                await scheduler.schedule(writer, invoice, trigger, 41)
                cancelled = await scheduler.schedule(writer, invoice, At(due), 99)
                await cancelled.unschedule()

                await source.startup()
                try:
                    [previous] = await source.get_schedules()
                    assert previous.args == [41]
                    assert previous.labels["topic_path"] == topic
                    editor = await scheduler.get_schedule(source, schedule_id)
                    other = await scheduler.get_schedule(source, schedule_id)
                    assert editor is not None and other is not None
                    results = await gather(
                        editor.pause(), other.pause(), return_exceptions=True
                    )
                    assert results.count(None) == 1
                    assert (
                        sum(
                            isinstance(result, ScheduleConflictError)
                            for result in results
                        )
                        == 1
                    )
                    assert await source.get_schedules() == []
                    with pytest.raises(ScheduledTaskCancelledError):
                        await source.pre_send(previous)

                    await source.post_send(previous)
                    [parked] = await writer.get_schedules()
                    assert parked.time == datetime.max.replace(tzinfo=UTC)
                    assert parked.schedule_id == schedule_id

                    paused = await scheduler.get_schedule(source, schedule_id)
                    assert paused is not None and paused.status == "paused"
                    assert paused.trigger == At(due)
                    recurring = Cron("0 9 * * *", offset=timedelta(hours=2))
                    await paused.reschedule(recurring)
                finally:
                    await source.shutdown()

                await source.startup()
                try:
                    current = await scheduler.get_schedule(source, schedule_id)
                    assert current is not None and current.status == "paused"
                    assert current.trigger == recurring
                    await current.reschedule(At(due))
                    await current.resume()
                    [resumed] = await writer.get_schedules()
                    assert resumed.time == due and resumed.args == [41]

                    snapshot = await scheduler.schedule(source, invoice, trigger, 42)
                    await scheduler.schedule(source, invoice, trigger, 42)
                    with pytest.raises(ScheduleConflictError):
                        await snapshot.unschedule()
                    await source.post_send(snapshot.task)
                    [active] = await writer.get_schedules()
                    assert active.args == [42] and active.schedule_id == schedule_id
                finally:
                    await source.shutdown()
            finally:
                await writer.shutdown()

            worker = app.create_broker()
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
