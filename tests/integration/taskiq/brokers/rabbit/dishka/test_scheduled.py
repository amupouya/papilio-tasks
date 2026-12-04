from asyncio import create_task, run, timeout
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, aclosing
from datetime import UTC, datetime, timedelta
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from dishka import Provider, Scope, make_async_container
from taskiq import TaskiqMessage
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.scheduler.created_schedule import CreatedSchedule

from papilio_tasks.taskiq.brokers.rabbit import RabbitApp, RabbitRouter
from papilio_tasks.taskiq.dependencies.dishka import (
    TaskiqProvider,
    service_task,
    setup_dishka,
)
from papilio_tasks.taskiq.schedulers.composition import At, Scheduler


def test_persisted_schedule_resolves_its_service_method_only_at_execution() -> None:
    rabbit_url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    redis_url = environ.get("PAPILIO_TEST_REDIS_URL")
    if rabbit_url is None or redis_url is None:
        pytest.skip(
            "Set the RabbitMQ and Redis test URLs to verify a scheduled method."
        )

    from papilio_tasks.taskiq.schedulers.sources.redis import ListRedisScheduleSource

    opened: list[str] = []
    closed: list[str] = []
    name = f"service-task-{uuid4().hex}"

    class BillingService:
        def __init__(self, message: TaskiqMessage) -> None:
            self.message = message

        def issue(self, invoice_id: str, /, *, tag: str) -> str:
            assert self.message.task_name == "billing.issue"
            return f"{tag}:{invoice_id}"

    async def request(message: TaskiqMessage) -> AsyncGenerator[BillingService, None]:
        opened.append(message.task_id)
        try:
            yield BillingService(message)
        finally:
            closed.append(message.task_id)

    billing = RabbitRouter(queue=name)
    issue = service_task(BillingService, BillingService.issue)
    invoice = billing.task(issue, name="billing.issue")
    app = RabbitApp(rabbit_url, exchange=name, queue=name)
    app.include_router(billing)

    async def verify() -> None:
        provider = Provider(scope=Scope.REQUEST)
        provider.provide(request)
        container = make_async_container(provider, TaskiqProvider())
        backend = InmemoryResultBackend[str]()
        worker = setup_dishka(container, app.worker().with_result_backend(backend))
        worker.is_worker_process = True

        source = ListRedisScheduleSource(redis_url, prefix=name)
        scheduler = Scheduler(app.worker(), sources=[source])
        writer = ListRedisScheduleSource(redis_url, prefix=name)
        async with timeout(15), AsyncExitStack() as stack:
            stack.push_async_callback(container.close)
            await writer.startup()
            try:
                due = At(datetime.now(UTC) - timedelta(seconds=1))
                scheduled = await scheduler.schedule(
                    writer, invoice, due, "INV-42", tag="paid"
                )
                assert_type(scheduled, CreatedSchedule[str])
            finally:
                await writer.shutdown()

            await source.startup()
            try:
                (record,) = await source.get_schedules()
                assert record.schedule_id == scheduled.schedule_id
                assert record.task_name == "billing.issue"
                assert record.args == ["INV-42"]
                assert record.kwargs == {"tag": "paid"}
                assert record.labels["queue_name"] == name
                assert opened == []
            finally:
                await source.shutdown()

            await stack.enter_async_context(worker)
            deliveries = await stack.enter_async_context(aclosing(worker.listen()))
            args = SchedulerArgs(scheduler, [], configure_logging=False)
            runtime = create_task(run_scheduler(args))
            try:
                receiver = Receiver(worker, max_async_tasks=4)
                await receiver.callback(await anext(deliveries), raise_err=True)
                (task_id,) = opened
                assert closed == [task_id]
                result = await backend.get_result(task_id)
                assert result.raise_for_error().return_value == "paid:INV-42"
            finally:
                runtime.cancel()
                await runtime

    run(verify())
