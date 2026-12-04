from asyncio import Event, create_task, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from os import environ
from uuid import uuid4

import pytest
from taskiq import ScheduleSource, TaskiqMessage
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from zmq import LAST_ENDPOINT

from papilio_tasks.taskiq import Cron, Interval, Retry, TaskOptions
from papilio_tasks.taskiq.brokers.zmq import ZeroMQApp, ZeroMQBroker, ZeroMQRouter
from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware


@pytest.mark.parametrize("stored_retry", [False, True], ids=["inline", "redis-retry"])
def test_zeromq_beat_waits_for_subscription_and_dispatches_registered_tasks(
    stored_retry: bool,
) -> None:
    redis_url = environ.get("PAPILIO_TEST_REDIS_URL") if stored_retry else None
    if stored_retry and redis_url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to verify ZeroMQ scheduled retry.")

    publisher_bound = Event()
    endpoint = "tcp://127.0.0.1:*"
    brokers: list[ZeroMQBroker] = []

    class ObservedBroker(ZeroMQBroker):
        async def wait_for_worker(self, *, timeout: float | None = 5) -> None:
            nonlocal endpoint
            endpoint = self.socket.getsockopt_string(LAST_ENDPOINT)
            publisher_bound.set()
            await super().wait_for_worker(timeout=timeout)

    def factory() -> ZeroMQBroker:
        broker = ObservedBroker(zmq_pub_host="tcp://127.0.0.1:*", zmq_sub_host=endpoint)
        brokers.append(broker)
        return broker

    app = ZeroMQApp(broker_factory=factory)
    billing = ZeroMQRouter()
    daily: TaskOptions = {
        "name": "billing.close_day",
        "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
        "retry": Retry(1, on=(TimeoutError,)),
        "labels": {"feature": "billing", "level": 2},
    }
    attempts: list[str] = []

    @billing.task(**daily)
    async def close_day() -> str:
        attempts.append("daily")
        if stored_retry and attempts.count("daily") == 1:
            raise TimeoutError("Billing is temporarily unavailable")
        return "closed"

    @billing.task(name="billing.refresh", schedule=Interval(300), retry=False)
    async def refresh() -> None:
        attempts.append("refresh")

    app.include_router(billing)

    async def verify() -> None:
        async with timeout(15), AsyncExitStack() as stack:
            sources: list[ScheduleSource] = []
            writer: ScheduleSource | None = None
            if redis_url is not None:
                from papilio_tasks.taskiq.schedulers.sources.redis import (
                    ListRedisScheduleSource,
                )

                prefix = f"papilio-zmq-{uuid4().hex}"
                writer = ListRedisScheduleSource(redis_url, prefix=prefix)
                await writer.startup()
                stack.push_async_callback(writer.shutdown)
                sources.append(ListRedisScheduleSource(redis_url, prefix=prefix))

            scheduler = app.create_scheduler(sources=sources)
            args = SchedulerArgs(
                scheduler, [], update_interval=1, configure_logging=False
            )
            runtime = create_task(run_scheduler(args))
            try:
                await publisher_bound.wait()
                worker = app.create_broker()
                backend = InmemoryResultBackend[str]()
                worker.with_result_backend(backend)
                if writer is not None:
                    worker.with_middlewares(
                        SmartRetryMiddleware(default_delay=1, schedule_source=writer)
                    )
                receiver = Receiver(worker)
                scheduled: list[TaskiqMessage] = []
                async with worker, aclosing(worker.listen()) as deliveries:
                    for _ in range(3 if stored_retry else 2):
                        payload = await anext(deliveries)
                        message = worker.formatter.loads(payload)
                        message.parse_labels()
                        scheduled.append(message)
                        await receiver.callback(payload, raise_err=True)

                    cron = [
                        message
                        for message in scheduled
                        if message.task_name == "billing.close_day"
                    ]
                    first = cron[0]
                    assert first.labels["schedule_id"] == "daily"
                    assert first.labels["feature"] == "billing"
                    assert first.labels["level"] == 2
                    assert first.labels["max_retries"] == 2
                    assert "types_of_exceptions" not in first.labels
                    (interval,) = [
                        message
                        for message in scheduled
                        if message.task_name == "billing.refresh"
                    ]
                    assert interval.labels["schedule_id"]
                    assert interval.labels["retry_on_error"] is False
                    if writer is not None:
                        assert len(cron) == 2
                        assert cron[1].task_id == first.task_id
                        assert str(cron[1].labels["_retries"]) == "1"
                        while await writer.get_schedules():
                            await sleep(0.05)
                    else:
                        assert len(cron) == 1
                    result = await backend.get_result(first.task_id)
                    assert result.raise_for_error().return_value == "closed"
            finally:
                runtime.cancel()
                await runtime

        assert len(brokers) == 2
        assert all(broker.socket.closed and broker.context.closed for broker in brokers)

    run(verify())


def test_zeromq_scheduler_closes_its_publisher_after_subscription_timeout() -> None:
    async def verify() -> None:
        publisher = ZeroMQBroker(zmq_pub_host="tcp://127.0.0.1:*")
        app = ZeroMQApp(broker_factory=lambda: publisher)
        scheduler = app.create_scheduler(subscription_timeout=0.01)
        with pytest.raises(TimeoutError):
            await scheduler.startup()
        assert publisher.socket.closed and publisher.context.closed

    run(verify())
