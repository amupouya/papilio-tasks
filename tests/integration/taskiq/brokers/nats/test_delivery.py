from asyncio import TaskGroup, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from functools import partial
from os import environ
from typing import assert_type
from uuid import uuid4

import pytest
from nats.aio.client import Client
from nats.js import JetStreamContext
from taskiq.abc.broker import AsyncBroker
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.nats import (
    ConsumerConfig,
    NatsApp,
    NatsBroker,
    NatsRouter,
    PullBasedJetStreamBroker,
    PushBasedJetStreamBroker,
)

_Transport = NatsBroker | PullBasedJetStreamBroker | PushBasedJetStreamBroker


async def _consume(broker: AsyncBroker, count: int) -> None:
    receiver = Receiver(broker)
    async with aclosing(broker.listen()) as deliveries:
        for _ in range(count):
            message = await anext(deliveries)
            await receiver.callback(message, raise_err=True)


@pytest.mark.parametrize(
    "transport", [NatsBroker, PullBasedJetStreamBroker, PushBasedJetStreamBroker]
)
def test_nats_routes_tasks_through_one_producer(transport: type[_Transport]) -> None:
    url = environ.get("PAPILIO_TEST_NATS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_NATS_URL to run the NATS integration test.")

    name = f"papilio_{uuid4().hex}"
    default = f"{name}.jobs.default"
    billing = f"{name}.jobs.billing"
    priority = f"{name}.priority.retry"
    brokers: list[_Transport] = []
    received: list[tuple[str, int]] = []

    def factory(*, subject: str) -> _Transport:
        if transport is NatsBroker:
            broker = NatsBroker(url, subject=subject, queue="workers")
        else:
            assert transport in (PullBasedJetStreamBroker, PushBasedJetStreamBroker)
            broker = transport(url, subject=subject, stream_name=name)
        brokers.append(broker)
        return broker

    app = NatsApp(subject=default, broker_factory=factory)
    reports = NatsRouter()
    invoices = NatsRouter(subject=billing)

    @reports.task
    async def report(value: int) -> int:
        received.append((default, value))
        return value

    @invoices.task
    async def invoice(value: int) -> None:
        received.append((billing, value))

    @invoices.task(subject=priority)
    async def retry(value: int) -> None:
        received.append((priority, value))

    app.include_router(reports)
    app.include_router(invoices)
    assert not brokers

    async def verify() -> None:
        admin = Client()
        async with timeout(15), AsyncExitStack() as stack:
            stack.push_async_callback(admin.close)
            await admin.connect(url)
            jetstream = JetStreamContext(admin)
            producer = await stack.enter_async_context(app.producer())
            if transport is not NatsBroker:
                stream = await jetstream.stream_info(name)
                assert stream.state.consumer_count == 0

            workers = [
                (app.create_broker(subject=f"{name}.jobs.*"), 2),
                (app.create_broker(subject=priority), 1),
            ]
            for worker, _ in workers:
                worker.is_worker_process = True
                stack.push_async_callback(worker.shutdown)
                await worker.startup()

            async with TaskGroup() as listeners:
                for worker, count in workers:
                    listeners.create_task(_consume(worker, count))
                if transport is NatsBroker:
                    await sleep(0)
                    for worker, _ in workers:
                        await worker.client.flush()

                job = await producer.send(report, value=1)
                assert_type(job, AsyncTaskiqTask[int])
                await producer.send(invoice, value=2)
                await producer.send(retry, value=3)

            if transport is not NatsBroker:
                for worker, _ in workers:
                    assert not isinstance(worker, NatsBroker)
                    await worker.client.flush()
                    config = worker.consumer_config
                    assert config is not None and config.durable_name
                    consumer = await jetstream.consumer_info(name, config.durable_name)
                    assert consumer.config.filter_subject == worker.subject
                    assert consumer.num_ack_pending == 0

        assert sorted(received) == sorted([(default, 1), (billing, 2), (priority, 3)])
        assert len(brokers) == 3 and all(broker.client.is_closed for broker in brokers)

    run(verify())


@pytest.mark.parametrize(
    "transport", [PullBasedJetStreamBroker, PushBasedJetStreamBroker]
)
def test_jetstream_redelivers_unacknowledged_work_after_worker_restart(
    transport: type[PullBasedJetStreamBroker | PushBasedJetStreamBroker],
) -> None:
    url = environ.get("PAPILIO_TEST_NATS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_NATS_URL to run the NATS integration test.")

    name = f"papilio_{uuid4().hex}"
    consumer = ConsumerConfig(durable_name="billing", ack_wait=0.3)
    factory = partial(transport, url, stream_name=name, consumer_config=consumer)
    app = NatsApp(subject=f"{name}.billing", broker_factory=factory)
    router = NatsRouter()
    received: list[int] = []

    @router.task
    async def invoice(value: int) -> None:
        received.append(value)

    app.include_router(router)

    async def verify() -> None:
        async with timeout(15), app.producer() as producer:
            await producer.send(invoice, value=42)
            first_worker = app.create_broker()
            first_worker.is_worker_process = True
            async with first_worker, aclosing(first_worker.listen()) as deliveries:
                await anext(deliveries)
            replacement = app.create_broker()
            replacement.is_worker_process = True
            async with replacement:
                await _consume(replacement, 1)

        assert received == [42]
        assert consumer.filter_subject is None

    run(verify())
