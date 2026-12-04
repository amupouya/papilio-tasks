from asyncio import create_task, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from logging import INFO
from os import environ
from uuid import uuid4

import pytest
from taskiq import ScheduledTask
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver

from papilio_tasks.taskiq import Retry
from papilio_tasks.taskiq.brokers.rabbit import RabbitApp, RabbitRouter
from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware, TaskLoggingMiddleware
from papilio_tasks.taskiq.schedulers.composition import Scheduler


def test_smart_retry_dispatches_a_stored_attempt_through_beat(
    caplog: pytest.LogCaptureFixture,
) -> None:
    rabbit_url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    redis_url = environ.get("PAPILIO_TEST_REDIS_URL")
    if rabbit_url is None or redis_url is None:
        pytest.skip("Set the RabbitMQ and Redis test URLs to verify scheduled retry.")

    from papilio_tasks.taskiq.schedulers.sources.redis import ListRedisScheduleSource

    name = f"retry-beat-{uuid4().hex}"
    router = RabbitRouter(queue=name)
    received: list[str] = []
    stored: list[ScheduledTask] = []

    class ObserveSource(ListRedisScheduleSource):
        async def add_schedule(self, schedule: ScheduledTask) -> None:
            await super().add_schedule(schedule)
            stored.append(schedule)

    @router.task(retry=Retry(max_retries=1, on=(TimeoutError,)))
    async def report(value: str) -> str:
        received.append(value)
        if len(received) == 1:
            raise TimeoutError("Report temporarily unavailable")
        return value

    app = RabbitApp(rabbit_url, exchange=name, queue=name)
    app.include_router(router)
    writer = ObserveSource(redis_url, prefix=name)
    source = ListRedisScheduleSource(redis_url, prefix=name)
    scheduler = Scheduler(app.worker(), sources=[source])
    backend = InmemoryResultBackend[str]()
    worker = app.worker().with_result_backend(backend)
    log_name = "papilio_tasks.taskiq.tasks"
    caplog.set_level(INFO, logger=log_name)
    middleware = SmartRetryMiddleware(default_delay=1, schedule_source=writer)
    worker.with_middlewares(middleware, TaskLoggingMiddleware())
    worker.is_worker_process = True

    async def verify() -> None:
        async with timeout(15), AsyncExitStack() as stack:
            await writer.startup()
            stack.push_async_callback(writer.shutdown)
            await stack.enter_async_context(worker)
            deliveries = await stack.enter_async_context(aclosing(worker.listen()))
            async with app.producer() as producer:
                job = await producer.send(report, "INV-42")
            receiver = Receiver(worker, max_async_tasks=4)
            await receiver.callback(await anext(deliveries), raise_err=True)
            assert not await backend.is_result_ready(job.task_id)
            assert len(stored) == 1
            assert stored[0].task_id == job.task_id
            assert stored[0].labels["queue_name"] == name
            assert "delay" not in stored[0].labels

            arguments = SchedulerArgs(
                scheduler, [], update_interval=1, configure_logging=False
            )
            runtime = create_task(run_scheduler(arguments))
            try:
                await receiver.callback(await anext(deliveries), raise_err=True)
                final = await backend.get_result(job.task_id)
                assert final.raise_for_error().return_value == "INV-42"
                assert received == ["INV-42", "INV-42"]
                logs = [record for record in caplog.records if record.name == log_name]
                assert [vars(record)["task_retry_count"] for record in logs] == [0, 1]
                while await writer.get_schedules():
                    await sleep(0.1)
            finally:
                runtime.cancel()
                await runtime

    run(verify())
