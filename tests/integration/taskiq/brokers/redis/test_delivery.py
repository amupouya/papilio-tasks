from asyncio import TaskGroup, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.redis import (
    ListQueueBroker,
    PubSubBroker,
    RedisApp,
    RedisRouter,
    RedisStreamBroker,
)

_Broker = ListQueueBroker | PubSubBroker | RedisStreamBroker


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

        def factory(*, queue_name: str) -> _Broker:
            if broker_type is RedisStreamBroker and queue_name == billing:
                broker = RedisStreamBroker(
                    url,
                    queue_name=queue_name,
                    additional_streams={priority: ">"},
                    client_name=client_name,
                )
            else:
                broker = broker_type(
                    url, queue_name=queue_name, client_name=client_name
                )
            brokers.append(broker)
            return broker

        app = RedisApp(queue=default, broker_factory=factory)
        reports = RedisRouter()
        invoices = RedisRouter(queue=billing)

        @reports.task
        async def report(value: int) -> int:
            received.append((default, value))
            return value

        @invoices.task
        async def invoice(value: int) -> int:
            received.append((billing, value))
            return value

        @invoices.task(queue=priority)
        async def retry(value: int) -> int:
            received.append((priority, value))
            return value

        app.include_router(reports)
        app.include_router(invoices)
        assert not brokers

        async def consume(worker: _Broker, count: int) -> None:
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
