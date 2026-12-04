from asyncio import TaskGroup, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from taskiq import AsyncBroker
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.redis_list import (
    ListQueueBroker,
    RedisListApp,
    RedisListRouter,
)
from papilio_tasks.taskiq.brokers.redis_pubsub import (
    PubSubBroker,
    RedisPubSubApp,
    RedisPubSubRouter,
)
from papilio_tasks.taskiq.brokers.redis_stream import (
    RedisStreamApp,
    RedisStreamBroker,
    RedisStreamRouter,
)

_Broker = ListQueueBroker | PubSubBroker | RedisStreamBroker
_Router = RedisListRouter | RedisPubSubRouter | RedisStreamRouter


@pytest.mark.parametrize(
    "broker_type", [ListQueueBroker, PubSubBroker, RedisStreamBroker]
)
def test_redis_routes_tasks_to_native_workers(broker_type: type[_Broker]) -> None:
    url = environ.get("PAPILIO_TEST_REDIS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run the Redis integration test.")

    async def verify() -> None:
        client_name = f"papilio-{uuid4().hex}"
        default = f"{client_name}:default"
        billing = f"{client_name}:billing"
        priority = f"{client_name}:priority"
        brokers: list[_Broker] = []
        received: list[tuple[str, int]] = []

        async def report(value: int) -> int:
            received.append((default, value))
            return value

        async def invoice(value: int) -> int:
            received.append((billing, value))
            return value

        async def retry(value: int) -> int:
            received.append((priority, value))
            return value

        def declare(reports: _Router, invoices: _Router) -> None:
            reports.task(report)
            invoices.task(invoice)
            invoices.task(retry, queue=priority)

        app: RedisListApp | RedisPubSubApp | RedisStreamApp
        if broker_type is RedisStreamBroker:

            def stream_factory(*, queue_name: str) -> RedisStreamBroker:
                extra: dict[str, str | int] = (
                    {priority: ">"} if queue_name == billing else {}
                )
                broker = RedisStreamBroker(
                    url,
                    queue_name=queue_name,
                    additional_streams=extra,
                    client_name=client_name,
                )
                brokers.append(broker)
                return broker

            app = RedisStreamApp(queue=default, broker_factory=stream_factory)
            stream_reports = RedisStreamRouter()
            stream_invoices = RedisStreamRouter(queue=billing)
            declare(stream_reports, stream_invoices)
            app.include_router(stream_reports)
            app.include_router(stream_invoices)
        elif broker_type is PubSubBroker:

            def pubsub_factory(*, queue_name: str) -> PubSubBroker:
                broker = PubSubBroker(
                    url, queue_name=queue_name, client_name=client_name
                )
                brokers.append(broker)
                return broker

            app = RedisPubSubApp(queue=default, broker_factory=pubsub_factory)
            pubsub_reports = RedisPubSubRouter()
            pubsub_invoices = RedisPubSubRouter(queue=billing)
            declare(pubsub_reports, pubsub_invoices)
            app.include_router(pubsub_reports)
            app.include_router(pubsub_invoices)
        else:

            def list_factory(*, queue_name: str) -> ListQueueBroker:
                broker = ListQueueBroker(
                    url, queue_name=queue_name, client_name=client_name
                )
                brokers.append(broker)
                return broker

            app = RedisListApp(queue=default, broker_factory=list_factory)
            list_reports = RedisListRouter()
            list_invoices = RedisListRouter(queue=billing)
            declare(list_reports, list_invoices)
            app.include_router(list_reports)
            app.include_router(list_invoices)

        assert not brokers

        async def consume(worker: AsyncBroker, count: int) -> None:
            deliveries = worker.listen()
            async with aclosing(deliveries):
                receiver = Receiver(worker)
                for _ in range(count):
                    message = await anext(deliveries)
                    await receiver.callback(message, raise_err=True)

        client = Redis.from_url(url)  # pyright: ignore[reportUnknownMemberType]
        async with client, timeout(15):
            async with AsyncExitStack() as stack:
                selections = (
                    ((default, 1), (billing, 2))
                    if broker_type is RedisStreamBroker
                    else ((default, 1), (billing, 1), (priority, 1))
                )
                workers = [
                    (app.create_broker(queue=name), count) for name, count in selections
                ]
                for worker, _ in workers:
                    worker.is_worker_process = True
                    stack.push_async_callback(worker.shutdown)
                    await worker.startup()

                producer = await stack.enter_async_context(app.producer())
                async with TaskGroup() as listeners:
                    for worker, count in workers:
                        listeners.create_task(consume(worker, count))
                    if broker_type is PubSubBroker:
                        while True:
                            subscriptions = await client.pubsub_numsub(  # pyright: ignore[reportUnknownMemberType]
                                default, billing, priority
                            )
                            if all(count == 1 for _, count in subscriptions):
                                break
                            await sleep(0.01)

                    job = await producer.send(report, value=1)
                    assert_type(job, AsyncTaskiqTask[int])
                    await producer.send(invoice, value=2)
                    await producer.send(retry, value=3)

                if broker_type is RedisStreamBroker:
                    for name in (default, billing, priority):
                        pending = await client.xpending(name, "taskiq")
                        assert pending["pending"] == 0

            assert sorted(received) == sorted(
                [(default, 1), (billing, 2), (priority, 3)]
            )
            assert len(brokers) == len(workers) + 1
            with pytest.raises(ValueError, match="not registered"):
                await producer.send(report, value=4)
            while True:
                connections = await client.client_list()  # pyright: ignore[reportUnknownMemberType]
                if all(connection["name"] != client_name for connection in connections):
                    break
                await sleep(0.01)

    run(verify())
