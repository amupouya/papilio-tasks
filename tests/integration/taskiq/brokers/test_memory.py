from asyncio import Event, TaskGroup, create_task, run, sleep, timeout
from typing import assert_type, cast

import pytest
from taskiq import Context, TaskiqDepends, TaskiqEvents, TaskiqMessage, TaskiqState
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq import Cron, Interval, Retry, TaskOptions
from papilio_tasks.taskiq.brokers.memory import (
    InMemoryApp,
    InMemoryBroker,
    InMemoryRouter,
)
from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware

_CONTEXT = cast(Context, TaskiqDepends())


def test_in_memory_brokers_keep_task_registrations_independent() -> None:
    async def round_trip() -> None:
        first = InMemoryBroker(max_stored_results=10)
        second = InMemoryBroker(max_stored_results=20)

        @first.task(task_name="increment")
        async def increment_once(value: int) -> int:
            return value + 1

        @second.task(task_name="increment")
        async def increment_twice(value: int) -> int:
            return value + 2

        async with first, second:
            first_job = await increment_once.kiq(40)
            second_job = await increment_twice.kiq(40)
            first_result = await first_job.wait_result(timeout=5)
            second_result = await second_job.wait_result(timeout=5)

        assert_type(first_result.return_value, int)
        assert first_result.return_value == 41
        assert second_result.return_value == 42

    run(round_trip())


def test_in_memory_app_runs_modules_on_one_broker_and_drains_on_exit() -> None:
    events: list[str] = []
    brokers: list[InMemoryBroker] = []

    def factory() -> InMemoryBroker:
        broker = InMemoryBroker(max_stored_results=10)
        brokers.append(broker)

        @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
        def closed(_: TaskiqState) -> None:
            events.append("closed")

        return broker

    async def issue_invoice(invoice_id: str) -> str:
        return invoice_id.upper()

    def generate_report(*, rows: int = 2) -> int:
        return rows + 1

    async def finish_pending() -> None:
        await sleep(0)
        events.append("finished")

    billing_tasks = (issue_invoice,)
    reporting_tasks = (generate_report, finish_pending)
    app = InMemoryApp(broker_factory=factory)
    app.include_tasks(*billing_tasks)
    app.include_tasks(*reporting_tasks)
    assert not brokers

    async def verify() -> None:
        async with app.run() as runner:
            invoice_task = runner.task(issue_invoice)
            report_task = runner.task(generate_report)
            pending_task = runner.task(finish_pending)
            invoice_job = await invoice_task.kiq(invoice_id="inv-42")
            report_job = await report_task.kiq()
            assert_type(invoice_job, AsyncTaskiqTask[str])
            assert_type(report_job, AsyncTaskiqTask[int])
            invoice = await invoice_job.wait_result(timeout=5)
            report = await report_job.wait_result(timeout=5)
            assert invoice.return_value == "INV-42"
            assert report.return_value == 3
            await pending_task.kiq()

        assert events == ["finished", "closed"]
        assert len(brokers) == 1
        with pytest.raises(ValueError, match="not registered"):
            runner.task(issue_invoice)

        async with app.run() as next_run:
            next_invoice_task = next_run.task(issue_invoice)
            assert next_invoice_task.broker is not invoice_task.broker
            assert next_invoice_task.task_name == invoice_task.task_name
            assert issue_invoice.__name__ == "issue_invoice"
            assert "issue_invoice__taskiq_original" not in globals()
            next_job = await next_invoice_task.kiq(invoice_id="inv-43")
            next_invoice = await next_job.wait_result(timeout=5)
            assert next_invoice.return_value == "INV-43"

    run(verify())


def test_in_memory_executes_typed_schedules_and_drains_retries() -> None:
    billing = InMemoryRouter()
    options: TaskOptions = {
        "name": "billing.close_day",
        "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
        "retry": Retry(1, on=(TimeoutError,)),
        "labels": {"feature": "billing", "level": 2},
    }

    async def verify() -> None:
        manual: list[TaskiqMessage] = []
        scheduled: dict[str, TaskiqMessage] = {}
        retry_started = Event()
        allow_retry = Event()
        schedules_ran = Event()
        events: list[str] = []

        def factory() -> InMemoryBroker:
            broker = InMemoryBroker().with_middlewares(SimpleRetryMiddleware())

            @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
            def close(_: TaskiqState) -> None:
                events.append("closed")

            return broker

        @billing.task(**options)
        async def close_day(context: Context = _CONTEXT) -> str:
            message = context.message
            if "schedule_id" in message.labels:
                scheduled[message.task_name] = message
                if len(scheduled) == 2:
                    schedules_ran.set()
                return "closed"
            manual.append(message)
            if len(manual) == 1:
                raise TimeoutError("Billing is temporarily unavailable")
            retry_started.set()
            await allow_retry.wait()
            events.append("retried")
            return "closed"

        @billing.task(name="billing.refresh", schedule=Interval(300), retry=False)
        async def refresh(context: Context = _CONTEXT) -> None:
            message = context.message
            scheduled[message.task_name] = message
            if len(scheduled) == 2:
                schedules_ran.set()

        async def release_retry() -> None:
            await retry_started.wait()
            await sleep(0)
            allow_retry.set()

        app = InMemoryApp(broker_factory=factory)
        app.include_router(billing)

        async with timeout(12):
            async with TaskGroup() as jobs:
                jobs.create_task(release_retry())
                async with app.run() as runner:
                    task = runner.task(close_day)
                    job = await task.kiq()
                    assert_type(job, AsyncTaskiqTask[str])

            assert events == ["retried", "closed"]
            result = await job.get_result()
            assert result.raise_for_error().return_value == "closed"
            assert [message.task_id for message in manual] == [job.task_id] * 2
            assert manual[0].task_name == "billing.close_day"
            assert manual[0].labels["feature"] == "billing"
            assert manual[0].labels["level"] == 2
            assert manual[0].labels["max_retries"] == 2
            assert manual[1].labels["_retries"] == 1

            scheduler = app.create_scheduler()
            arguments = SchedulerArgs(scheduler, [], configure_logging=False)
            runtime = create_task(run_scheduler(arguments))
            try:
                await schedules_ran.wait()
                daily = scheduled["billing.close_day"]
                interval = scheduled["billing.refresh"]
                assert daily.labels["schedule_id"] == "daily"
                assert daily.labels["feature"] == "billing"
                assert interval.labels["schedule_id"]
                assert interval.labels["retry_on_error"] is False
            finally:
                runtime.cancel()
                await runtime

        assert events == ["retried", "closed", "closed"]

    run(verify())
