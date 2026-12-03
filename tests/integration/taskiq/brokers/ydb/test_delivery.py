from asyncio import Event, TaskGroup, run, timeout
from contextlib import AsyncExitStack
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask
from taskiq_ydb import YdbBroker as NativeBroker

from papilio_tasks.taskiq.brokers.ydb import DriverConfig, YdbApp, YdbBroker, YdbRouter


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
