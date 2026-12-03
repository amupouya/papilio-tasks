from asyncio import create_task, gather, run, sleep, timeout, to_thread
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from functools import partial
from uuid import uuid4

from taskiq import ScheduledTask, ScheduleSource
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq_redis import RedisClusterScheduleSource as NativeClusterSource

from papilio_tasks.taskiq.brokers.redis import (
    ListQueueClusterBroker,
    ListQueueSentinelBroker,
    RedisApp,
    RedisRouter,
)
from papilio_tasks.taskiq.schedulers.composition import At, Scheduler
from papilio_tasks.taskiq.schedulers.sources.redis import (
    RedisClusterScheduleSource,
    RedisSentinelScheduleSource,
)

from ...._redis_topologies import HOST, Cluster, Sentinel, command


async def _dispatch(
    app: RedisApp[ListQueueClusterBroker] | RedisApp[ListQueueSentinelBroker],
    scheduler: Scheduler,
    source: ScheduleSource,
) -> None:
    worker = app.worker()
    worker.is_worker_process = True
    args = SchedulerArgs(scheduler, [], configure_logging=False)
    async with timeout(12), worker:
        runtime = create_task(run_scheduler(args))
        try:
            receiver = Receiver(worker)
            async with aclosing(worker.listen()) as deliveries:
                message = await anext(deliveries)
                await receiver.callback(message, raise_err=True)
            while await source.get_schedules():
                await sleep(0.01)
        finally:
            runtime.cancel()
            await runtime


def test_cluster_dispatches_native_records_across_slots(cluster: Cluster) -> None:
    prefix = f"papilio-schedules-{uuid4().hex}"
    queue = f"{prefix}:jobs"
    factory = partial(ListQueueClusterBroker, cluster.url)
    app = RedisApp(queue=queue, broker_factory=factory)
    routes = RedisRouter()
    received: list[int] = []

    @routes.task
    async def report(value: int) -> None:
        received.append(value)

    app.include_router(routes)

    async def verify() -> None:
        broker = app.worker()
        (task_name,) = broker.get_all_tasks()
        writer = NativeClusterSource(cluster.url, prefix=prefix)
        source = RedisClusterScheduleSource(
            cluster.url, prefix=prefix, client_name=prefix
        )
        scheduler = Scheduler(broker, sources=[source])
        now = datetime.now(UTC) - timedelta(seconds=1)
        keys = [f"{prefix}:report-1", f"{prefix}:report-2"]
        assert writer.redis.keyslot(keys[0]) != writer.redis.keyslot(keys[1])
        try:
            for index in (1, 2):
                record = ScheduledTask(
                    task_name=task_name,
                    schedule_id=f"report-{index}",
                    labels={"queue_name": queue},
                    args=[index],
                    kwargs={},
                    time=now,
                )
                await writer.add_schedule(record)
        finally:
            await writer.shutdown()

        try:
            records = await source.get_schedules()
            assert {record.schedule_id for record in records} == {
                "report-1",
                "report-2",
            }
            await source.delete_schedule("report-2")
            await _dispatch(app, scheduler, source)
            assert received == [1]
        finally:
            await source.shutdown()

        clients = await gather(
            *(to_thread(command, port, "CLIENT", "LIST") for port in cluster.ports)
        )
        assert all(f"name={prefix} " not in reply for reply in clients)

    run(verify())


def test_sentinel_source_dispatches_after_primary_promotion(sentinel: Sentinel) -> None:
    prefix = f"papilio-schedules-{uuid4().hex}"
    sentinels = [(HOST, sentinel.port)]
    factory = partial(ListQueueSentinelBroker, sentinels, sentinel.name)
    app = RedisApp(queue=f"{prefix}:jobs", broker_factory=factory)
    routes = RedisRouter()
    received: list[int] = []

    @routes.task
    async def report(value: int) -> None:
        received.append(value)

    app.include_router(routes)

    async def verify() -> None:
        source = RedisSentinelScheduleSource(
            sentinels,
            sentinel.name,
            prefix=prefix,
            client_name=prefix,
            sentinel_kwargs={"client_name": prefix},
        )
        scheduler = Scheduler(app.worker(), sources=[source])
        await source.startup()
        try:
            assert await source.get_schedules() == []
            before = await to_thread(command, sentinel.port, "CLIENT", "LIST")
            assert f"name={prefix} " in before

            await to_thread(sentinel.promote_replica)
            due = datetime.now(UTC)
            await scheduler.schedule(source, report, At(due), 42)
            await _dispatch(app, scheduler, source)
            assert received == [42]
        finally:
            await source.shutdown()

        after = await to_thread(command, sentinel.port, "CLIENT", "LIST")
        assert f"name={prefix} " not in after

    run(verify())
