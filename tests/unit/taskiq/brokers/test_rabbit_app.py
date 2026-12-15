from asyncio import run
from unittest.mock import patch

import pytest

from papilio_tasks.taskiq import Cron, Interval
from papilio_tasks.taskiq.brokers.rabbit import AioPikaBroker, RabbitApp, RabbitRouter
from papilio_tasks.taskiq.schedulers.composition import ScheduleRouter


def test_router_conflict_does_not_partly_register_tasks() -> None:
    app = RabbitApp("amqp://unused", exchange="jobs", queue="default")
    billing = RabbitRouter(queue="billing")
    analytics = RabbitRouter(exchange="analytics")

    @billing.task
    async def invoice() -> None: ...

    @analytics.task(queue="metrics")
    async def aggregate() -> None: ...

    @analytics.task(queue="billing")
    async def summarize() -> None: ...

    app.include_router(billing)
    with patch.object(AioPikaBroker, "startup") as startup:
        with pytest.raises(
            ValueError, match="Conflicting configuration for queue 'billing'"
        ):
            app.include_router(analytics)
        with pytest.raises(
            ValueError, match="No tasks are registered on exchange 'analytics'"
        ):
            app.create_broker(exchange="analytics")
        with pytest.raises(ValueError, match="already registered"):
            app.include_router(billing)
        # Neither the rejected task nor its queue binding may leak.
        retry = RabbitRouter(exchange="reports", queue="metrics")
        retry.task(aggregate)
        app.include_router(retry)
        startup.assert_not_called()

    worker = app.create_broker(queues="billing")
    tasks = worker.get_all_tasks()
    assert {task.original_func for task in tasks.values()} == {invoice}


def test_producer_closes_brokers_when_another_exchange_fails_to_start() -> None:
    app = RabbitApp("amqp://unused", exchange="jobs", queue="default")
    jobs = RabbitRouter()
    analytics = RabbitRouter(exchange="analytics", queue="metrics")

    @jobs.task
    async def report() -> None: ...

    @analytics.task
    async def aggregate() -> None: ...

    app.include_router(jobs)
    app.include_router(analytics)
    started: list[AioPikaBroker] = []
    closed: list[AioPikaBroker] = []

    async def startup(broker: AioPikaBroker) -> None:
        started.append(broker)
        if len(started) == 2:
            raise RuntimeError("Connection failed.")

    async def shutdown(broker: AioPikaBroker) -> None:
        closed.append(broker)

    async def enter_producer() -> None:
        async with app.producer():
            pytest.fail("The producer must not start after a broker failure.")

    with (
        patch.object(AioPikaBroker, "startup", startup),
        patch.object(AioPikaBroker, "shutdown", shutdown),
        pytest.raises(RuntimeError, match="Connection failed"),
    ):
        run(enter_producer())
    assert len(started) == 2
    assert closed == started[::-1]


def test_inline_schedule_conflicts_with_the_same_native_label() -> None:
    app = RabbitApp("amqp://unused", exchange="jobs", queue="billing")
    billing = RabbitRouter()
    raw_schedule = [{"interval": 60}]

    @billing.task(schedule=Interval(300), labels={"schedule": raw_schedule})
    async def report() -> None: ...

    with pytest.raises(ValueError, match="reserved labels.*schedule"):
        app.include_router(billing)
    with pytest.raises(ValueError, match="No tasks are registered"):
        app.create_broker()


def test_inline_schedule_id_cannot_be_reused_in_schedule_router() -> None:
    app = RabbitApp("amqp://unused", exchange="jobs", queue="billing")
    billing = RabbitRouter()

    @billing.task(schedule=Cron("* * * * *", schedule_id="billing:daily"))
    async def report() -> None: ...

    app.include_router(billing)
    scheduler = app.create_scheduler()
    schedules = ScheduleRouter()
    schedules.add(report, Interval(300, schedule_id="billing:daily"))

    with pytest.raises(ValueError, match="billing:daily.*already declared"):
        scheduler.include_router(schedules)


def test_inline_schedule_rejects_a_required_message_argument() -> None:
    app = RabbitApp("amqp://unused", exchange="jobs", queue="billing")
    billing = RabbitRouter()

    @billing.task(name="billing.invoice", schedule=Interval(300))
    async def invoice(invoice_id: str) -> str:
        return invoice_id

    app.include_router(billing)
    with pytest.raises(TypeError, match=r"billing\.invoice.*ScheduleRouter\.add"):
        app.create_scheduler()
