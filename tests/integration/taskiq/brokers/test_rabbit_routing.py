from asyncio import run, timeout
from contextlib import AsyncExitStack, aclosing
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from taskiq.acks import AckableMessage
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.rabbit import (
    AioPikaBroker,
    Exchange,
    Queue,
    RabbitApp,
    RabbitRouter,
)


def test_router_defaults_and_overrides_deliver_to_real_queues() -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip(
            "Set PAPILIO_TEST_RABBITMQ_URL to run the RabbitMQ integration test."
        )

    async def verify() -> None:
        suffix = uuid4().hex
        jobs_exchange = f"jobs-{suffix}"
        analytics_exchange = f"analytics-{suffix}"
        default_queue = f"default-{suffix}"
        billing_queue = f"billing-{suffix}"
        priority_queue = f"priority-{suffix}"
        analytics_queue = f"metrics-{suffix}"
        configurations: list[tuple[str, tuple[str, ...]]] = []
        instances: list[AioPikaBroker] = []
        received: list[tuple[str, str]] = []

        def factory(url: str, exchange: Exchange, queues: list[Queue]) -> AioPikaBroker:
            names = tuple(queue.name for queue in queues)
            configurations.append((exchange.name, names))
            broker = AioPikaBroker(url, exchange=exchange, task_queues=queues, qos=5)
            instances.append(broker)
            return broker

        app = RabbitApp(
            url, exchange=jobs_exchange, queue=default_queue, broker_factory=factory
        )
        billing = RabbitRouter(queue=billing_queue)
        reports = RabbitRouter()
        analytics = RabbitRouter(exchange=analytics_exchange, queue=analytics_queue)
        priority = Queue(name=priority_queue, routing_key="priority.invoice")

        @billing.task
        async def invoice(value: str) -> str:
            received.append((billing_queue, value))
            return value

        @billing.task(queue=priority)
        def retry(value: str) -> int:
            received.append((priority_queue, value))
            return len(value)

        @reports.task
        async def report(value: str) -> None:
            received.append((default_queue, value))

        @analytics.task
        async def aggregate(value: str) -> None:
            received.append((analytics_queue, value))

        app.include_router(billing)
        app.include_router(reports)
        app.include_router(analytics)
        assert not instances

        jobs = app.create_broker()
        metrics = app.create_broker(exchange=analytics_exchange)
        dedicated = app.create_broker(queues=(priority_queue,))
        jobs.is_worker_process = True
        metrics.is_worker_process = True
        registered = dedicated.get_all_tasks()
        assert {task.original_func for task in registered.values()} == {retry}
        assert configurations[2] == (jobs_exchange, (priority_queue,))

        async def consume_from(worker: AioPikaBroker, queues: tuple[str, ...]) -> None:
            channel = worker.read_channel
            assert channel is not None
            receiver = Receiver(worker, max_async_tasks=4)
            for name in queues:
                queue = await channel.get_queue(name)
                message = await queue.get(timeout=5)
                assert message is not None
                delivery = AckableMessage(data=message.body, ack=message.ack)
                await receiver.callback(delivery, raise_err=True)
                assert (name, "first") in received

        async with timeout(20), AsyncExitStack() as stack:
            for worker in (jobs, metrics):
                stack.push_async_callback(worker.shutdown)
                await worker.startup()
            producer = await stack.enter_async_context(app.producer())
            assert configurations[3:] == [
                (jobs_exchange, (billing_queue, priority_queue, default_queue)),
                (analytics_exchange, (analytics_queue,)),
            ]
            invoice_job = await producer.send(invoice, value="first")
            retry_job = await producer.send(retry, value="first")
            assert_type(invoice_job, AsyncTaskiqTask[str])
            assert_type(retry_job, AsyncTaskiqTask[int])
            await producer.send(report, value="first")
            await producer.send(aggregate, value="first")
            await consume_from(jobs, (billing_queue, priority_queue, default_queue))
            await consume_from(metrics, (analytics_queue,))

            await producer.send(invoice, value="second")
            await producer.send(retry, value="second")
            await producer.send(report, value="second")
            deliveries = jobs.listen()
            receiver = Receiver(jobs, max_async_tasks=4)
            async with aclosing(deliveries):
                for _ in range(3):
                    message = await anext(deliveries)
                    await receiver.callback(message, raise_err=True)

        assert sorted(received) == sorted(
            [
                (billing_queue, "first"),
                (billing_queue, "second"),
                (priority_queue, "first"),
                (priority_queue, "second"),
                (default_queue, "first"),
                (default_queue, "second"),
                (analytics_queue, "first"),
            ]
        )
        assert all(
            broker.write_conn is not None and broker.write_conn.is_closed
            for broker in (jobs, metrics, *instances[3:])
        )

    run(verify())
