from asyncio import Event, TaskGroup, create_task, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from functools import partial
from os import environ
from time import monotonic
from typing import assert_type
from urllib.request import Request, urlopen
from uuid import uuid4

import pytest
from taskiq import TaskiqMessage
from taskiq.acks import AckableMessage
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq import Cron, Interval, Retry, TaskOptions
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
from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware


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
            first = app.create_broker()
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
                (app.create_broker(), 3),
                (app.create_broker(billing), 1),
                (app.create_broker(Subscription(priority.name, subscriptions[0])), 1),
                (app.create_broker(Subscription(priority.name, subscriptions[1])), 1),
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


def test_service_bus_sends_typed_tasks_through_beat_and_native_delayed_retry() -> None:
    connection = environ.get("PAPILIO_TEST_SERVICE_BUS_CONNECTION")
    admin = environ.get("PAPILIO_TEST_SERVICE_BUS_ADMIN")
    if connection is None or admin is None:
        pytest.skip(
            "Set the Service Bus connection and admin endpoints for integration."
        )

    name = f"papilio-{uuid4().hex[:12]}"
    queue = Queue(f"{name}-billing")
    topic = Topic(f"{name}-priority")
    subscription = Subscription(topic.name, "processing")
    _provision(admin, queue.name, "Queue")
    _provision(admin, topic.name, "Topic")
    path = f"{topic.name}/Subscriptions/{subscription.name}"
    _provision(admin, path, "Subscription")
    client_factory = partial(ServiceBusClient.from_connection_string, connection)

    def factory(
        destinations: tuple[Destination, ...], source: Source | None
    ) -> ServiceBusBroker:
        return ServiceBusBroker(
            client_factory,
            destinations=destinations,
            source=source,
            operation_timeout=10,
        )

    billing = ServiceBusRouter(destination=queue)
    options: TaskOptions = {
        "name": "billing.close_day",
        "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
        "retry": Retry(1, on=(TimeoutError,)),
        "labels": {"feature": "billing", "level": 2},
    }
    attempts = 0

    @billing.task(**options)
    async def close_day() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise TimeoutError("Billing is temporarily unavailable")
        return "closed"

    @billing.task(
        name="billing.refresh", destination=topic, schedule=Interval(300), retry=False
    )
    async def refresh() -> None:
        pass

    app = ServiceBusApp(destination=queue, broker_factory=factory)
    app.include_router(billing)
    backend = InmemoryResultBackend[str]()
    worker = app.create_broker().with_result_backend(backend)
    worker.with_middlewares(SmartRetryMiddleware(default_delay=2))
    dedicated = app.create_broker(subscription)
    worker.is_worker_process = dedicated.is_worker_process = True
    scheduler = app.create_scheduler()

    def decode(delivery: AckableMessage) -> TaskiqMessage:
        message = worker.formatter.loads(delivery.data)
        message.parse_labels()
        return message

    async def verify() -> None:
        async with (
            timeout(25),
            worker,
            dedicated,
            aclosing(worker.listen()) as deliveries,
            aclosing(dedicated.listen()) as topic_deliveries,
        ):
            async with app.producer() as producer:
                sent = await producer.send(close_day)
                assert_type(sent, AsyncTaskiqTask[str])

            initial = await anext(deliveries)
            manual = decode(initial)
            assert manual.task_id == sent.task_id
            assert manual.task_name == "billing.close_day"
            assert manual.labels["entity_name"] == queue.name
            assert manual.labels["feature"] == "billing"
            assert manual.labels["level"] == 2
            assert manual.labels["max_retries"] == 2
            assert "types_of_exceptions" not in manual.labels
            receiver = Receiver(worker)
            failed_at = monotonic()
            await receiver.callback(initial, raise_err=True)
            assert not await backend.is_result_ready(sent.task_id)

            retry = await anext(deliveries)
            assert monotonic() - failed_at >= 1.8
            retried = decode(retry)
            assert retried.task_id == sent.task_id
            assert retried.labels["entity_name"] == queue.name
            assert retried.labels["_retries"] == 1
            await receiver.callback(retry, raise_err=True)
            result = await backend.get_result(sent.task_id)
            assert result.raise_for_error().return_value == "closed"

            runtime = create_task(
                run_scheduler(SchedulerArgs(scheduler, [], configure_logging=False))
            )
            try:
                cron = await anext(deliveries)
                cron_message = decode(cron)
                assert cron_message.task_name == "billing.close_day"
                assert cron_message.labels["schedule_id"] == "daily"
                assert cron_message.labels["entity_name"] == queue.name
                await receiver.callback(cron, raise_err=True)

                interval = await anext(topic_deliveries)
                interval_message = decode(interval)
                assert interval_message.task_name == "billing.refresh"
                assert interval_message.labels["schedule_id"]
                assert interval_message.labels["entity_name"] == topic.name
                assert interval_message.labels["retry_on_error"] is False
                await Receiver(dedicated).callback(interval, raise_err=True)
            finally:
                runtime.cancel()
                await runtime

        assert attempts == 3

    run(verify())
