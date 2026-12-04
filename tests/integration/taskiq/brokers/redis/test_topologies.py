from asyncio import TaskGroup, gather, run, sleep, timeout, to_thread
from contextlib import aclosing
from functools import partial
from uuid import uuid4

import pytest
from taskiq.abc.broker import AsyncBroker
from taskiq.receiver import Receiver

from papilio_tasks.taskiq.brokers.redis_list import (
    ListQueueClusterBroker,
    ListQueueSentinelBroker,
    RedisListApp,
    RedisListRouter,
)
from papilio_tasks.taskiq.brokers.redis_pubsub import (
    PubSubSentinelBroker,
    RedisPubSubApp,
    RedisPubSubRouter,
)
from papilio_tasks.taskiq.brokers.redis_stream import (
    RedisStreamApp,
    RedisStreamClusterBroker,
    RedisStreamRouter,
    RedisStreamSentinelBroker,
)

from ..._redis_topologies import HOST, Cluster, Sentinel, command


async def _consume(broker: AsyncBroker, count: int) -> None:
    receiver = Receiver(broker)
    async with aclosing(broker.listen()) as deliveries:
        for _ in range(count):
            message = await anext(deliveries)
            await receiver.callback(message, raise_err=True)


async def _no_connections(port: int, name: str) -> None:
    while True:
        clients = await to_thread(command, port, "CLIENT", "LIST")
        if f"name={name} " not in clients:
            return
        await sleep(0.05)


@pytest.mark.parametrize("streams", [False, True], ids=["list", "streams"])
def test_cluster_delivers_tasks_and_follows_a_promoted_replica(
    cluster: Cluster, streams: bool
) -> None:
    # Redis Cluster reads multiple streams in one command, using a shared slot.
    name = f"papilio-{uuid4().hex}"
    queue = f"{{{name}}}:jobs"
    extra = f"{{{name}}}:priority"
    received: list[int] = []

    async def publish(value: int) -> int:
        received.append(value)
        return value

    async def prioritize(value: int) -> None:
        received.append(value)

    app: RedisListApp | RedisStreamApp
    if streams:
        stream_factory = partial(
            RedisStreamClusterBroker, cluster.url, client_name=name
        )
        app = RedisStreamApp(
            queue=queue,
            broker_factory=partial(stream_factory, additional_streams={extra: ">"}),
        )
        stream_router = RedisStreamRouter()
        stream_router.task(publish)
        stream_router.task(prioritize, queue=extra)
        app.include_router(stream_router)
    else:
        list_factory = partial(ListQueueClusterBroker, cluster.url, client_name=name)
        app = RedisListApp(queue=queue, broker_factory=list_factory)
        list_router = RedisListRouter()
        list_router.task(publish)
        list_router.task(prioritize, queue=extra)
        app.include_router(list_router)

    async def verify() -> None:
        worker = app.create_broker()
        worker.is_worker_process = True
        async with timeout(55), worker, app.producer() as producer:
            await producer.send(publish, 1)
            if streams:
                await producer.send(prioritize, 2)
                await _consume(worker, 2)
                assert isinstance(worker, RedisStreamClusterBroker)
                for stream in (queue, extra):
                    pending = await worker.redis.xpending(stream, "taskiq")
                    assert pending["pending"] == 0
            else:
                await _consume(worker, 1)
                await to_thread(cluster.promote_replica, queue)
                await producer.send(publish, 2)
                await _consume(worker, 1)

        assert sorted(received) == [1, 2]
        async with timeout(5):
            await gather(*(_no_connections(port, name) for port in cluster.ports))

    run(verify())


_SentinelBroker = (
    ListQueueSentinelBroker | PubSubSentinelBroker | RedisStreamSentinelBroker
)


@pytest.mark.parametrize(
    "broker_type",
    [ListQueueSentinelBroker, PubSubSentinelBroker, RedisStreamSentinelBroker],
)
def test_sentinel_delivers_tasks_and_releases_discovery_clients(
    sentinel: Sentinel, broker_type: type[_SentinelBroker]
) -> None:
    name = f"papilio-{uuid4().hex}"
    sentinels = [(HOST, sentinel.port)]
    received: list[int] = []

    async def publish(value: int) -> None:
        received.append(value)

    options = {"client_name": name}
    app: RedisListApp | RedisPubSubApp | RedisStreamApp
    if broker_type is ListQueueSentinelBroker:
        list_factory = partial(
            ListQueueSentinelBroker,
            sentinels,
            sentinel.name,
            client_name=name,
            sentinel_kwargs=options,
        )
        app = RedisListApp(queue=name, broker_factory=list_factory)
        list_router = RedisListRouter()
        list_router.task(publish)
        app.include_router(list_router)
    elif broker_type is PubSubSentinelBroker:
        pubsub_factory = partial(
            PubSubSentinelBroker,
            sentinels,
            sentinel.name,
            client_name=name,
            sentinel_kwargs=options,
        )
        app = RedisPubSubApp(queue=name, broker_factory=pubsub_factory)
        pubsub_router = RedisPubSubRouter()
        pubsub_router.task(publish)
        app.include_router(pubsub_router)
    else:
        stream_factory = partial(
            RedisStreamSentinelBroker,
            sentinels,
            sentinel.name,
            client_name=name,
            sentinel_kwargs=options,
        )
        app = RedisStreamApp(queue=name, broker_factory=stream_factory)
        stream_router = RedisStreamRouter()
        stream_router.task(publish)
        app.include_router(stream_router)

    async def verify() -> None:
        primary = await to_thread(sentinel.primary_port)
        worker = app.create_broker()
        worker.is_worker_process = True
        async with timeout(55), worker, app.producer() as producer:
            async with TaskGroup() as listeners:
                listeners.create_task(_consume(worker, 1))
                if broker_type is PubSubSentinelBroker:
                    while True:
                        subscribers = await to_thread(
                            command, primary, "PUBSUB", "NUMSUB", name
                        )
                        if subscribers.splitlines()[-1] == "1":
                            break
                        await sleep(0.05)
                await producer.send(publish, 1)

            discovery = await to_thread(command, sentinel.port, "CLIENT", "LIST")
            assert f"name={name} " in discovery
            if broker_type is ListQueueSentinelBroker:
                await to_thread(sentinel.promote_replica)
                await producer.send(publish, 2)
                await _consume(worker, 1)

        assert received == ([1, 2] if broker_type is ListQueueSentinelBroker else [1])
        async with timeout(5):
            await _no_connections(sentinel.port, name)

    run(verify())
