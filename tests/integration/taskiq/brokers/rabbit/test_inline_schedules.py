from asyncio import create_task, run, timeout
from contextlib import AsyncExitStack
from os import environ
from typing import Annotated, assert_type
from uuid import uuid4

import pytest
from taskiq import Context, TaskiqDepends
from taskiq.acks import AckableMessage
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq import Cron, Interval, TaskOptions
from papilio_tasks.taskiq.brokers.rabbit import RabbitApp, RabbitRouter
from papilio_tasks.taskiq.schedulers.composition import Scheduler


def test_one_rabbit_router_serves_manual_sends_and_beat() -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL to verify RabbitMQ schedules.")

    async def verify() -> None:
        suffix = uuid4().hex
        billing_queue = f"billing-{suffix}"
        cache_queue = f"cache-{suffix}"
        app = RabbitApp(url, exchange=f"jobs-{suffix}", queue=billing_queue)
        billing = RabbitRouter()
        daily: TaskOptions = {
            "name": "billing.close_day",
            "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
            "labels": {"feature": "billing"},
        }
        executed: list[str] = []

        @billing.task(**daily)
        async def close_day() -> str:
            executed.append("close_day")
            return "closed"

        @billing.task(name="billing.refresh", queue=cache_queue, schedule=Interval(300))
        async def refresh(context: Annotated[Context, TaskiqDepends()]) -> None:
            executed.append(context.message.task_name)

        app.include_router(billing)
        worker = app.worker()
        worker.is_worker_process = True
        scheduler = Scheduler(app.worker())

        async with timeout(18), AsyncExitStack() as stack:
            stack.push_async_callback(worker.shutdown)
            await worker.startup()
            channel = worker.read_channel
            assert channel is not None
            receiver = Receiver(worker, max_async_tasks=4)
            billing_delivery = await channel.get_queue(billing_queue)
            cache_delivery = await channel.get_queue(cache_queue)

            async with app.producer() as producer:
                sent = await producer.send(close_day)
                assert_type(sent, AsyncTaskiqTask[str])
            manual_message = await billing_delivery.get(timeout=5)
            assert manual_message is not None
            manual = worker.formatter.loads(manual_message.body)
            assert manual.task_id == sent.task_id
            assert manual.task_name == "billing.close_day"
            assert manual.labels["feature"] == "billing"
            assert "schedule" not in manual.labels
            assert "schedule_id" not in manual.labels
            await receiver.callback(
                AckableMessage(data=manual_message.body, ack=manual_message.ack),
                raise_err=True,
            )

            runtime = create_task(
                run_scheduler(SchedulerArgs(scheduler, [], configure_logging=False))
            )
            try:
                for queue, name in (
                    (billing_delivery, "billing.close_day"),
                    (cache_delivery, "billing.refresh"),
                ):
                    async with queue.iterator() as messages:
                        delivery = await anext(messages)
                        message = worker.formatter.loads(delivery.body)
                        assert message.task_name == name
                        assert message.labels["schedule_id"]
                        if name == "billing.close_day":
                            assert message.labels["schedule_id"] == "daily"
                            assert message.labels["feature"] == "billing"
                        await receiver.callback(
                            AckableMessage(data=delivery.body, ack=delivery.ack),
                            raise_err=True,
                        )
            finally:
                runtime.cancel()
                await runtime

        assert executed == ["close_day", "close_day", "billing.refresh"]

    run(verify())
