from asyncio import Event, create_task, run, sleep, timeout
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, aclosing
from datetime import UTC, datetime, timedelta
from os import environ
from typing import assert_type, cast
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError
from taskiq import BrokerMessage, Context, ScheduledTask, TaskiqDepends
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.serializers import PickleSerializer

from papilio_tasks.taskiq.brokers.redis_list import (
    ListQueueBroker,
    RedisListApp,
    RedisListRouter,
)
from papilio_tasks.taskiq.schedulers import (
    At,
    Cron,
    Interval,
    ScheduleConflictError,
    ScheduleHandle,
)
from papilio_tasks.taskiq.schedulers.sources.redis import (
    ListRedisScheduleSource,
    RedisScheduleSource,
)

_CONTEXT = cast(Context, TaskiqDepends())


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
        prefix = f"papilio:{uuid4().hex}"
        destination = f"{prefix}:billing"

        def factory(*, queue_name: str) -> ListQueueBroker:
            return ListQueueBroker(redis_url, queue_name=queue_name)

        routes = RedisListRouter(queue=destination)
        received: list[int] = []

        @routes.task
        def invoice(value: int) -> int:
            received.append(value)
            return value

        app = RedisListApp(queue=f"{prefix}:default", broker_factory=factory)
        app.include_router(routes)
        source = source_type(redis_url, prefix=prefix, client_name=prefix)
        scheduler = app.create_scheduler(queue=destination, sources=[source])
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
                assert_type(cancelled, ScheduleHandle[int])
                await cancelled.pause()
                paused = await scheduler.get_schedule(writer, cancelled.schedule_id)
                assert paused is not None
                assert paused.status == "paused"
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

            worker = app.create_broker(queue=destination)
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


def test_redis_list_changes_the_record_and_dispatch_index_together() -> None:
    url = environ.get("PAPILIO_TEST_REDIS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run the Redis integration test.")

    prefix = f"papilio:{uuid4().hex}"
    destination = f"{prefix}:billing"
    schedule_id = "invoice"
    sending = Event()
    continue_send = Event()
    received: list[tuple[int, str]] = []

    class PausingBroker(ListQueueBroker):
        async def kick(self, message: BrokerMessage) -> None:
            if self.is_scheduler_process and not sending.is_set():
                sending.set()
                await continue_send.wait()
            await super().kick(message)

    def factory(*, queue_name: str) -> ListQueueBroker:
        return PausingBroker(url, queue_name=queue_name)

    routes = RedisListRouter(queue=destination)

    @routes.task
    async def invoice(value: int, context: Context = _CONTEXT) -> None:
        received.append((value, context.message.labels["schedule_id"]))

    app = RedisListApp(queue=destination, broker_factory=factory)
    app.include_router(routes)
    source = ListRedisScheduleSource(url, prefix=prefix)
    scheduler = app.create_scheduler(queue=destination, sources=[source])

    def time_index(when: datetime) -> str:
        return f"{prefix}:time:{when:%Y-%m-%dT%H:%M}"

    async def verify(redis_url: str) -> None:
        redis = Redis.from_url(redis_url)  # pyright: ignore[reportUnknownMemberType]
        async with timeout(15), AsyncExitStack() as stack:
            await stack.enter_async_context(redis)
            due = datetime.now(UTC) - timedelta(minutes=2)
            initial_index = time_index(due)
            task_name = f"{invoice.__module__}:{invoice.__name__}"
            legacy = ScheduledTask(
                task_name=task_name,
                schedule_id=schedule_id,
                time=due,
                args=[42],
                kwargs={},
                labels={"queue_name": destination},
            )
            serializer = PickleSerializer()
            encoded = serializer.dumpb(legacy.model_dump(mode="json"))
            data_key = f"{prefix}:data:{schedule_id}"
            await redis.set(data_key, encoded)
            await redis.rpush(initial_index, schedule_id)

            writer = ListRedisScheduleSource(redis_url, prefix=prefix)
            await writer.startup()
            stack.push_async_callback(writer.shutdown)
            job = await scheduler.get_schedule(writer, schedule_id)
            assert job is not None
            future = datetime.now(UTC) + timedelta(days=1)
            future_index = time_index(future)
            await redis.set(future_index, "wrong type")
            rejected_id = "rejected"
            with pytest.raises(ResponseError, match="schedule index must be a list"):
                await scheduler.schedule(
                    writer, invoice, At(future, schedule_id=rejected_id), 43
                )
            assert await scheduler.get_schedule(writer, rejected_id) is None
            with pytest.raises(ResponseError, match="schedule index must be a list"):
                await job.reschedule(At(future))
            assert job.trigger == At(due)
            assert await redis.get(data_key) == encoded
            assert await redis.lrange(initial_index, 0, -1) == [schedule_id.encode()]
            await redis.delete(future_index)

            await job.pause()
            assert not await redis.exists(initial_index)
            new_writer = ListRedisScheduleSource(redis_url, prefix=prefix)
            await new_writer.startup()
            stack.push_async_callback(new_writer.shutdown)
            loaded = await scheduler.get_schedule(new_writer, schedule_id)
            assert loaded is not None
            assert loaded.status == "paused"
            await loaded.reschedule(At(future))
            with pytest.raises(ScheduleConflictError):
                await job.resume()
            assert not await redis.exists(future_index)
            await loaded.resume()
            assert await redis.lrange(future_index, 0, -1) == [schedule_id.encode()]
            await loaded.reschedule(Interval(60))
            await loaded.reschedule(Interval(90))
            interval_index = f"{prefix}:interval"
            assert await redis.lrange(interval_index, 0, -1) == [schedule_id.encode()]
            assert not await redis.exists(future_index)
            await loaded.reschedule(Cron("0 8 * * *"))
            cron_index = f"{prefix}:cron"
            assert await redis.lrange(cron_index, 0, -1) == [schedule_id.encode()]
            assert not await redis.exists(interval_index)
            await loaded.reschedule(At(due))
            assert not await redis.exists(cron_index)

            worker = app.create_broker(queue=destination)
            worker.is_worker_process = True
            await stack.enter_async_context(worker)
            arguments = SchedulerArgs(
                scheduler, [], update_interval=1, configure_logging=False
            )
            runtime = create_task(run_scheduler(arguments))
            try:
                await sending.wait()
                next_time = datetime.now(UTC) + timedelta(seconds=2)
                await loaded.reschedule(At(next_time))
                assert not await redis.exists(initial_index)
                continue_send.set()

                receiver = Receiver(worker, max_async_tasks=4)
                async with aclosing(worker.listen()) as deliveries:
                    for _ in range(2):
                        await receiver.callback(await anext(deliveries), raise_err=True)
                assert received == [(42, schedule_id), (42, schedule_id)]
                while await scheduler.get_schedule(new_writer, schedule_id) is not None:
                    await sleep(0.05)
                assert not await redis.exists(time_index(next_time))
            finally:
                continue_send.set()
                runtime.cancel()
                await runtime

    run(verify(url))
