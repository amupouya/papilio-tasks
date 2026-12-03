from asyncio import Event, TaskGroup, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from functools import partial
from os import environ
from time import monotonic
from typing import assert_type
from urllib.request import Request, urlopen
from uuid import uuid4

import pytest
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.service_bus import (
    Destination,
    Queue,
    ServiceBusApp,
    ServiceBusBroker,
    ServiceBusClient,
    ServiceBusRouter,
    Source,
    Subscription,
    Topic,
)


def _provision(endpoint: str, path: str, entity: str, properties: str = "") -> None:
    data = (
        '<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">'
        f'<{entity}Description xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">'
        f"{properties}</{entity}Description></content></entry>"
    )
    request = Request(
        f"{endpoint.rstrip('/')}/{path}?api-version=2021-05",
        data=data.encode(),
        headers={"Content-Type": "application/atom+xml;type=entry"},
        method="PUT",
    )
    with urlopen(request, timeout=5) as response:
        assert response.status == 201


async def _consume(worker: ServiceBusBroker, count: int) -> None:
    receiver = Receiver(
        worker, run_startup=False, max_tasks_to_execute=count, max_async_tasks=4
    )
    await receiver.listen(Event())


def test_service_bus_routes_queue_and_topic_tasks_and_settles_after_execution() -> None:
    connection = environ.get("PAPILIO_TEST_SERVICE_BUS_CONNECTION")
    admin = environ.get("PAPILIO_TEST_SERVICE_BUS_ADMIN")
    if connection is None or admin is None:
        pytest.skip(
            "Set the Service Bus connection and admin endpoints for integration."
        )

    name = f"papilio-{uuid4().hex[:12]}"
    default = Queue(f"{name}-default")
    billing = Queue(f"{name}-billing")
    priority = Topic(f"{name}-priority")
    subscriptions = ("processing", "audit")
    _provision(admin, default.name, "Queue", "<LockDuration>PT5S</LockDuration>")
    _provision(admin, billing.name, "Queue")
    _provision(admin, priority.name, "Topic")
    for subscription in subscriptions:
        _provision(
            admin, f"{priority.name}/Subscriptions/{subscription}", "Subscription"
        )

    received: list[tuple[int, float]] = []
    client_factory = partial(ServiceBusClient.from_connection_string, connection)

    def factory(
        destinations: tuple[Destination, ...], source: Source | None
    ) -> ServiceBusBroker:
        return ServiceBusBroker(
            client_factory,
            destinations=destinations,
            source=source,
            max_lock_renewal_duration=30,
            operation_timeout=10,
        )

    app = ServiceBusApp(destination=default, broker_factory=factory)
    reports = ServiceBusRouter()
    invoices = ServiceBusRouter(destination=billing)

    @reports.task
    async def report(value: int) -> int:
        if value == 1:
            await sleep(5.5)
        received.append((value, monotonic()))
        return value

    @invoices.task
    async def invoice(value: int) -> None:
        received.append((value, monotonic()))

    @invoices.task(destination=priority)
    async def retry(value: int) -> None:
        received.append((value, monotonic()))

    app.include_router(reports)
    app.include_router(invoices)

    async def verify() -> None:
        async with timeout(35), app.producer() as producer:
            job = await producer.send(report, value=1)
            assert_type(job, AsyncTaskiqTask[int])
            first = app.worker()
            first.is_worker_process = True
            async with first, aclosing(first.listen()) as deliveries:
                delivery = await anext(deliveries)
                assert b'"args":' in delivery.data

            async with TaskGroup() as publications:
                publications.create_task(producer.send(report, value=2))
                publications.create_task(producer.send(report, value=3))
                publications.create_task(producer.send(invoice, value=4))
            sent_at = monotonic()
            await producer.kicker(retry).with_labels(delay=2).kiq(value=5)

            workers = (
                (app.worker(), 3),
                (app.worker(billing), 1),
                (app.worker(Subscription(priority.name, subscriptions[0])), 1),
                (app.worker(Subscription(priority.name, subscriptions[1])), 1),
            )
            async with AsyncExitStack() as stack:
                for worker, _count in workers:
                    worker.is_worker_process = True
                    await stack.enter_async_context(worker)
                async with TaskGroup() as listeners:
                    for worker, count in workers:
                        listeners.create_task(_consume(worker, count))

            assert sorted(value for value, _at in received) == [1, 2, 3, 4, 5, 5]
            assert all(at >= sent_at + 1.8 for value, at in received if value == 5)

            client = client_factory()
            async with client, client.get_queue_receiver(default.name) as reader:
                assert await reader.peek_messages(max_message_count=1) == []

    run(verify())
