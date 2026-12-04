from asyncio import TaskGroup, create_task, run, sleep, timeout
from contextlib import aclosing
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from taskiq import TaskiqMessage
from taskiq.acks import AckableMessage
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq import Cron, Interval, Retry, TaskOptions
from papilio_tasks.taskiq.brokers.nats import (
    NatsApp,
    NatsBroker,
    NatsRouter,
    PullBasedJetStreamBroker,
    PushBasedJetStreamBroker,
)
from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler

_Transport = NatsBroker | PullBasedJetStreamBroker | PushBasedJetStreamBroker


@pytest.mark.parametrize(
    "transport", [NatsBroker, PullBasedJetStreamBroker, PushBasedJetStreamBroker]
)
def test_nats_uses_the_same_task_options_for_manual_retry_and_beat(
    transport: type[_Transport],
) -> None:
    url = environ.get("PAPILIO_TEST_NATS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_NATS_URL to verify NATS task declarations.")

    stream = f"papilio_{uuid4().hex}"
    default = f"{stream}.billing.daily"
    priority = f"{stream}.billing.priority"
    subscription = f"{stream}.billing.*"
    billing = NatsRouter(subject=default)
    daily: TaskOptions = {
        "name": "billing.close_day",
        "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
        "retry": Retry(1, on=(TimeoutError,)),
        "labels": {"feature": "billing", "level": 2},
    }
    completed: list[str] = []

    @billing.task(**daily)
    async def close_day() -> str:
        completed.append("daily")
        if len(completed) == 1:
            raise TimeoutError("Billing is temporarily unavailable")
        return "closed"

    @billing.task(
        name="billing.refresh", subject=priority, schedule=Interval(300), retry=False
    )
    async def refresh() -> None:
        completed.append("refresh")

    def factory(*, subject: str) -> _Transport:
        if transport is NatsBroker:
            return NatsBroker(url, subject=subject)
        return transport(url, subject=subject, stream_name=stream)

    app = NatsApp(subject=default, broker_factory=factory)
    app.include_router(billing)
    backend = InmemoryResultBackend[str]()
    worker = app.worker(subject=subscription).with_result_backend(backend)
    worker.with_middlewares(SimpleRetryMiddleware(default_retry_label=True))
    worker.is_worker_process = True
    scheduler = Scheduler(app.worker(subject=subscription))

    def decode(delivery: bytes | AckableMessage) -> TaskiqMessage:
        data = delivery.data if isinstance(delivery, AckableMessage) else delivery
        message = worker.formatter.loads(data)
        message.parse_labels()
        return message

    async def verify() -> None:
        async with timeout(18), worker, aclosing(worker.listen()) as deliveries:
            receiver = Receiver(worker)
            async with TaskGroup() as listeners:
                first = listeners.create_task(anext(deliveries))
                if isinstance(worker, NatsBroker):
                    await sleep(0)
                    await worker.client.flush()
                async with app.producer() as producer:
                    sent = await producer.send(close_day)
                    assert_type(sent, AsyncTaskiqTask[str])

            initial = first.result()
            manual = decode(initial)
            assert manual.task_id == sent.task_id
            assert manual.task_name == "billing.close_day"
            assert manual.labels["nats_subject"] == default
            assert manual.labels["feature"] == "billing"
            assert manual.labels["level"] == 2
            assert manual.labels["max_retries"] == 2
            assert {"schedule", "schedule_id", "types_of_exceptions"}.isdisjoint(
                manual.labels
            )
            await receiver.callback(initial, raise_err=True)

            retry = await anext(deliveries)
            retried = decode(retry)
            assert retried.task_id == sent.task_id
            assert retried.labels["nats_subject"] == default
            assert retried.labels["_retries"] == 1
            await receiver.callback(retry, raise_err=True)
            result = await backend.get_result(sent.task_id)
            assert result.raise_for_error().return_value == "closed"

            arguments = SchedulerArgs(scheduler, [], configure_logging=False)
            runtime = create_task(run_scheduler(arguments))
            try:
                scheduled: dict[str, TaskiqMessage] = {}
                for _ in range(2):
                    delivery = await anext(deliveries)
                    message = decode(delivery)
                    scheduled[message.task_name] = message
                    await receiver.callback(delivery, raise_err=True)
                assert scheduled["billing.close_day"].labels["schedule_id"] == "daily"
                assert scheduled["billing.close_day"].labels["nats_subject"] == default
                interval = scheduled["billing.refresh"]
                assert interval.labels["schedule_id"]
                assert interval.labels["nats_subject"] == priority
                assert interval.labels["retry_on_error"] is False
            finally:
                runtime.cancel()
                await runtime

        assert completed[:2] == ["daily", "daily"]
        assert sorted(completed[2:]) == ["daily", "refresh"]

    run(verify())
