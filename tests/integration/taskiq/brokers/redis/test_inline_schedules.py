from asyncio import create_task, run, timeout
from contextlib import aclosing
from os import environ
from typing import assert_type, cast
from uuid import uuid4

import pytest
from taskiq import Context, TaskiqDepends, TaskiqMessage
from taskiq.acks import AckableMessage
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq import Cron, Interval, Retry, TaskOptions
from papilio_tasks.taskiq.brokers.redis_stream import (
    RedisStreamApp,
    RedisStreamBroker,
    RedisStreamRouter,
)
from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware

_CONTEXT = cast(Context, TaskiqDepends())


def test_redis_uses_the_same_task_options_for_manual_retry_and_beat() -> None:
    url = environ.get("PAPILIO_TEST_REDIS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to verify Redis task declarations.")

    prefix = f"papilio-{uuid4().hex}"
    default = f"{prefix}:billing"
    priority = f"{prefix}:priority"
    billing = RedisStreamRouter(queue=default)
    policy: TaskOptions = {
        "name": "billing.close_day",
        "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
        "retry": Retry(1, on=(TimeoutError,)),
        "labels": {"name": "billing", "level": 2},
    }
    manual_attempts: list[str] = []

    @billing.task(**policy)
    async def close_day(ctx: Context = _CONTEXT) -> str:
        if "schedule_id" not in ctx.message.labels:
            manual_attempts.append(ctx.message.task_id)
            if len(manual_attempts) == 1:
                raise TimeoutError("Billing is temporarily unavailable")
        return "closed"

    @billing.task(
        name="billing.refresh", queue=priority, schedule=Interval(300), retry=False
    )
    async def refresh() -> None:
        return

    def factory(*, queue_name: str) -> RedisStreamBroker:
        return RedisStreamBroker(
            url, queue_name=queue_name, additional_streams={priority: ">"}
        )

    app = RedisStreamApp(queue=default, broker_factory=factory)
    app.include_router(billing)
    backend = InmemoryResultBackend[str]()
    worker = app.create_broker().with_result_backend(backend)
    worker.with_middlewares(SimpleRetryMiddleware(default_retry_label=True))
    worker.is_worker_process = True
    scheduler = app.create_scheduler()

    async def verify() -> None:
        async with timeout(18), worker, aclosing(worker.listen()) as deliveries:
            receiver = Receiver(worker)
            async with app.producer() as producer:
                sent = await producer.send(close_day)
                assert_type(sent, AsyncTaskiqTask[str])

            for attempt in (0, 1):
                delivery = await anext(deliveries)
                assert isinstance(delivery, AckableMessage)
                message = worker.formatter.loads(delivery.data)
                message.parse_labels()
                assert message.task_id == sent.task_id
                assert message.task_name == "billing.close_day"
                assert message.labels["queue_name"] == default
                assert message.labels["name"] == "billing"
                assert message.labels["level"] == 2
                assert message.labels["max_retries"] == 2
                assert message.labels.get("_retries", 0) == attempt
                assert {"schedule", "schedule_id", "types_of_exceptions"}.isdisjoint(
                    message.labels
                )
                await receiver.callback(delivery, raise_err=True)
            result = await backend.get_result(sent.task_id)
            assert result.raise_for_error().return_value == "closed"
            assert manual_attempts == [sent.task_id] * 2

            arguments = SchedulerArgs(scheduler, [], configure_logging=False)
            runtime = create_task(run_scheduler(arguments))
            try:
                scheduled: dict[str, TaskiqMessage] = {}
                for _ in range(2):
                    delivery = await anext(deliveries)
                    assert isinstance(delivery, AckableMessage)
                    message = worker.formatter.loads(delivery.data)
                    message.parse_labels()
                    scheduled[message.task_name] = message
                    await receiver.callback(delivery, raise_err=True)
                daily = scheduled["billing.close_day"]
                assert daily.labels["schedule_id"] == "daily"
                assert daily.labels["queue_name"] == default
                assert daily.labels["name"] == "billing"
                interval = scheduled["billing.refresh"]
                assert interval.labels["schedule_id"]
                assert interval.labels["queue_name"] == priority
                assert interval.labels["retry_on_error"] is False
            finally:
                runtime.cancel()
                await runtime

    run(verify())
