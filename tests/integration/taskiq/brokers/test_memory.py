from asyncio import run, sleep
from typing import assert_type

import pytest
from taskiq import TaskiqEvents, TaskiqState
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryBroker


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
