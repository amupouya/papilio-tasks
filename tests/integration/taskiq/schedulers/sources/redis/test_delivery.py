from asyncio import create_task, run, sleep, timeout
from collections.abc import AsyncIterator
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from os import environ
from typing import assert_type, cast
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.scheduler.created_schedule import CreatedSchedule

from papilio_tasks.taskiq.brokers.redis import ListQueueBroker, RedisApp, RedisRouter
from papilio_tasks.taskiq.schedulers.composition import At, Interval, Scheduler
from papilio_tasks.taskiq.schedulers.sources.redis import (
    ListRedisScheduleSource,
    RedisScheduleSource,
)


@pytest.mark.filterwarnings(
    "ignore:RedisScheduleSource is deprecated:DeprecationWarning"
)
@pytest.mark.parametrize("source_type", [ListRedisScheduleSource, RedisScheduleSource])
def test_redis_persists_and_delivers_one_time_schedule(
    source_type: type[ListRedisScheduleSource | RedisScheduleSource],
) -> None:
    url = environ.get("PAPILIO_TEST_REDIS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run the Redis integration test.")

    async def verify(redis_url: str) -> None:
        prefix = f"papilio-{uuid4().hex}"
        destination = f"{prefix}:billing"

        def factory(*, queue_name: str) -> ListQueueBroker:
            return ListQueueBroker(redis_url, queue_name=queue_name)

        routes = RedisRouter(queue=destination)
        received: list[int] = []

        @routes.task
        def invoice(value: int) -> int:
            received.append(value)
            return value

        app = RedisApp(queue=f"{prefix}:default", broker_factory=factory)
        app.include_router(routes)
        source = source_type(redis_url, prefix=prefix, client_name=prefix)
        scheduler = Scheduler(app.worker(queue=destination), sources=[source])
        client = Redis.from_url(redis_url)  # pyright: ignore[reportUnknownMemberType]
        async with client, timeout(12):
            writer = source_type(
                redis_url, prefix=prefix, client_name=f"{prefix}:writer"
            )
            await writer.startup()
            try:
                cancelled = await scheduler.schedule(
                    writer, invoice, Interval(60, schedule_id="cancel-me"), 99
                )
                assert_type(cancelled, CreatedSchedule[int])
                await cancelled.unschedule()
                created = await scheduler.schedule(
                    writer,
                    invoice,
                    At(
                        datetime.now(UTC) - timedelta(minutes=2),
                        schedule_id="invoice-42",
                    ),
                    value=42,
                )
                assert created.task.labels["queue_name"] == destination
            finally:
                await writer.shutdown()

            worker = app.worker(queue=destination)
            worker.is_worker_process = True
            await worker.startup()
            runtime = create_task(
                run_scheduler(SchedulerArgs(scheduler, [], configure_logging=False))
            )
            try:
                async with aclosing(worker.listen()) as deliveries:
                    await Receiver(worker).callback(
                        await anext(deliveries), raise_err=True
                    )
                assert received == [42]
                while await source.get_schedules():
                    await sleep(0.01)
            finally:
                runtime.cancel()
                await runtime
                await worker.shutdown()

            connections = await client.client_list()  # pyright: ignore[reportUnknownMemberType]
            assert all(
                connection["name"] not in {prefix, f"{prefix}:writer"}
                for connection in connections
            )
            keys = cast(
                "AsyncIterator[bytes | str]",
                client.scan_iter(f"{prefix}:*"),  # pyright: ignore[reportUnknownMemberType]
            )
            assert await anext(keys, None) is None

    run(verify(url))
