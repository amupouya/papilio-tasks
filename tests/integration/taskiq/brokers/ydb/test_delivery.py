from asyncio import Event, TaskGroup, create_task, run, timeout
from contextlib import AsyncExitStack, aclosing
from datetime import UTC, datetime, timedelta
from os import environ
from typing import assert_type
from uuid import NAMESPACE_URL, uuid4, uuid5

import pytest
from taskiq import TaskiqMessage
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask
from taskiq_ydb import YdbBroker as NativeBroker

from papilio_tasks.taskiq import Cron, Interval, Retry, TaskOptions
from papilio_tasks.taskiq.brokers.ydb import DriverConfig, YdbApp, YdbBroker, YdbRouter
from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler
from papilio_tasks.taskiq.schedulers.sources.ydb import YdbScheduleSource


async def _consume(worker: YdbBroker, count: int) -> None:
    receiver = Receiver(worker, run_startup=False, max_tasks_to_execute=count)
    await receiver.listen(Event())


@pytest.fixture
def driver_config() -> DriverConfig:
    endpoint = environ.get("PAPILIO_TEST_YDB_ENDPOINT")
    if endpoint is None:
        pytest.skip("Set PAPILIO_TEST_YDB_ENDPOINT to run YDB integration tests.")
    return DriverConfig(endpoint, environ.get("PAPILIO_TEST_YDB_DATABASE", "/local"))


def test_ydb_routes_module_tasks_and_resumes_existing_consumer_offsets(
    driver_config: DriverConfig,
) -> None:
    name = f"papilio_{uuid4().hex[:16]}"
    default, billing, priority = (
        f"{name}_default",
        f"{name}_billing",
        f"{name}_priority",
    )
    handled: list[tuple[str, int]] = []

    def factory(topics: tuple[str, ...]) -> YdbBroker:
        return YdbBroker(
            driver_config,
            topic_path=topics[0],
            topic_paths=topics[1:],
            connection_timeout=10,
        )

    app = YdbApp(topic_path=default, broker_factory=factory)
    reports = YdbRouter()
    invoices = YdbRouter(topic_path=billing)

    @reports.task
    async def report(value: int) -> int:
        handled.append((default, value))
        return value

    @invoices.task
    async def invoice(value: int) -> None:
        handled.append((billing, value))

    @invoices.task(topic_path=priority)
    async def retry(value: int) -> None:
        handled.append((priority, value))

    app.include_router(reports)
    app.include_router(invoices)

    async def verify() -> None:
        async with timeout(40), app.producer() as producer:
            job = await producer.send(report, value=1)
            assert_type(job, AsyncTaskiqTask[int])
            async with TaskGroup() as publications:
                publications.create_task(producer.send(report, value=2))
                publications.create_task(producer.send(invoice, value=3))
                publications.create_task(producer.send(retry, value=4))

            combined = app.worker(topics=(default, billing))
            dedicated = app.worker(topics=priority)
            assert combined.topics == (default, billing)
            assert dedicated.topics == (priority,)
            combined.is_worker_process = True
            dedicated.is_worker_process = True

            async with AsyncExitStack() as stack:
                await stack.enter_async_context(combined)
                await stack.enter_async_context(dedicated)
                async with TaskGroup() as listeners:
                    listeners.create_task(_consume(combined, 3))
                    listeners.create_task(_consume(dedicated, 1))

            assert sorted(handled) == sorted(
                [(default, 1), (default, 2), (billing, 3), (priority, 4)]
            )

            # The pinned native adapter can publish to the same topic and use
            # the same wire envelope. The restarted Papilio reader resumes it.
            native = NativeBroker(driver_config, topic_path=default)
            async with native:
                await producer.kicker(report).with_broker(native).kiq(value=5)

            restarted = app.worker(topics=default)
            restarted.is_worker_process = True
            async with restarted:
                await _consume(restarted, 1)
            assert handled[-1] == (default, 5)

    run(verify())


def test_ydb_workers_can_declare_the_same_new_topic(
    driver_config: DriverConfig,
) -> None:
    topic = f"papilio_{uuid4().hex[:16]}"
    workers = tuple(
        YdbBroker(driver_config, topic_path=topic, connection_timeout=10)
        for _ in range(3)
    )

    async def verify() -> None:
        async with timeout(20), AsyncExitStack() as stack:
            for worker in workers:
                worker.is_worker_process = True
                stack.push_async_callback(worker.shutdown)
            async with TaskGroup() as starts:
                for worker in workers:
                    starts.create_task(worker.startup())

    run(verify())


def test_ydb_routes_manual_periodic_and_persisted_retry_deliveries(
    driver_config: DriverConfig,
) -> None:
    namespace = f"papilio_{uuid4().hex[:16]}"
    daily = f"{namespace}_daily"
    priority = f"{namespace}_priority"
    table = f"{namespace}_schedules"
    billing = YdbRouter(topic_path=daily)
    options: TaskOptions = {
        "name": "billing.close_day",
        "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
        "retry": Retry(1, on=(TimeoutError,)),
        "labels": {"feature": "billing", "level": 2},
    }
    attempts = 0

    @billing.task(**options)
    async def close_day() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise TimeoutError("Billing is temporarily unavailable")
        return "closed"

    @billing.task(
        name="billing.refresh", topic_path=priority, schedule=Interval(300), retry=False
    )
    async def refresh() -> None:
        pass

    def factory(topics: tuple[str, ...]) -> YdbBroker:
        return YdbBroker(
            driver_config,
            topic_path=topics[0],
            topic_paths=topics[1:],
            connection_timeout=10,
        )

    app = YdbApp(topic_path=priority, broker_factory=factory)
    app.include_router(billing)
    writer = YdbScheduleSource(driver_config, table_name=table, pool_size=1)
    source = YdbScheduleSource(driver_config, table_name=table, pool_size=1)
    backend = InmemoryResultBackend[str]()
    worker = app.worker(topics=daily).with_result_backend(backend)
    worker.with_middlewares(
        SmartRetryMiddleware(default_delay=2, schedule_source=writer)
    )
    dedicated = app.worker(topics=priority)
    worker.is_worker_process = dedicated.is_worker_process = True
    scheduler = Scheduler(app.worker(), sources=[source])

    def decode(payload: bytes) -> TaskiqMessage:
        message = worker.formatter.loads(payload)
        message.parse_labels()
        return message

    async def verify() -> None:
        async with timeout(30), AsyncExitStack() as stack:
            await writer.startup()
            stack.push_async_callback(writer.shutdown)
            await stack.enter_async_context(worker)
            await stack.enter_async_context(dedicated)
            listener = await stack.enter_async_context(aclosing(worker.listen()))
            priority_listener = await stack.enter_async_context(
                aclosing(dedicated.listen())
            )
            async with app.producer() as producer:
                sent = await producer.send(close_day)
                assert_type(sent, AsyncTaskiqTask[str])

            initial = await anext(listener)
            manual = decode(initial)
            assert manual.task_id == sent.task_id
            assert manual.task_name == "billing.close_day"
            assert manual.labels["topic_path"] == daily
            assert manual.labels["feature"] == "billing"
            assert manual.labels["level"] == 2
            assert manual.labels["max_retries"] == 2
            receiver = Receiver(worker)
            before_failure = datetime.now(UTC)
            await receiver.callback(initial, raise_err=True)
            retry_id = uuid5(
                NAMESPACE_URL, f"papilio-taskiq/retry/{sent.task_id}/1"
            ).hex
            stored = await writer.read_schedule(retry_id)
            assert stored is not None
            assert stored.labels["topic_path"] == daily
            assert stored.time is not None
            assert stored.time >= before_failure + timedelta(seconds=2)
            assert not await backend.is_result_ready(sent.task_id)

            arguments = SchedulerArgs(
                scheduler, [], configure_logging=False, update_interval=1
            )
            runtime = create_task(run_scheduler(arguments))
            try:
                deliveries: dict[str, TaskiqMessage] = {}
                for _ in range(2):
                    delivery = await anext(listener)
                    message = decode(delivery)
                    assert message.task_name == "billing.close_day"
                    assert message.labels["topic_path"] == daily
                    if message.task_id == sent.task_id:
                        assert datetime.now(UTC) >= stored.time
                        assert str(message.labels["_retries"]) == "1"
                    deliveries[message.task_id] = message
                    await receiver.callback(delivery, raise_err=True)
                assert deliveries.pop(sent.task_id).labels["schedule_id"] == retry_id
                assert {
                    message.labels["schedule_id"] for message in deliveries.values()
                } == {"daily"}
                result = await backend.get_result(sent.task_id)
                assert result.raise_for_error().return_value == "closed"

                interval = decode(await anext(priority_listener))
                assert interval.task_name == "billing.refresh"
                assert interval.labels["topic_path"] == priority
                assert interval.labels["schedule_id"]
                assert interval.labels["retry_on_error"] is False
            finally:
                runtime.cancel()
                await runtime

        assert attempts == 3

    run(verify())
