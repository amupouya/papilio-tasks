from asyncio import Event, TaskGroup, create_task, run, timeout, to_thread
from collections.abc import Callable
from contextlib import AsyncExitStack
from functools import partial
from importlib.util import find_spec
from json import dumps, loads
from os import environ
from typing import Any, assert_type, cast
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
from papilio_tasks.taskiq.brokers.sqs import SQSApp, SQSRouter
from papilio_tasks.taskiq.brokers.sqs._binding import SQSBinding
from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler


def _request(endpoint: str, operation: str, **payload: object) -> dict[str, Any]:
    request = Request(
        endpoint,
        data=dumps(payload).encode(),
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": f"AmazonSQS.{operation}",
        },
    )
    with urlopen(request, timeout=5) as response:
        data = response.read()
        return cast(dict[str, Any], loads(data)) if data else {}


def _factory(
    endpoint: str, adapter: str, *, batching: bool = False
) -> Callable[[tuple[str, ...]], SQSBinding]:
    if adapter == "taskiq-sqs":
        from papilio_tasks.taskiq.brokers.sqs.capo import SQSBroker, SQSQueue

        def capo(queues: tuple[str, ...]) -> SQSBinding:
            return SQSBroker(
                tuple(
                    SQSQueue(
                        name=name,
                        wait_time_seconds=1,
                        is_batching_enabled=batching,
                        batch_timeout=60,
                        options=(
                            {
                                "ContentBasedDeduplication": "true",
                                "VisibilityTimeout": "1",
                            }
                            if name.endswith(".fifo")
                            else {}
                        ),
                    )
                    for name in queues
                ),
                endpoint_url=endpoint,
                aws_access_key_id="test",
                aws_secret_access_key="test",
            )

        return capo

    from papilio_tasks.taskiq.brokers.sqs.aio import SQSBroker as AioBroker
    from papilio_tasks.taskiq.brokers.sqs.aio import SQSQueue as AioQueue

    def aio(queues: tuple[str, ...]) -> SQSBinding:
        return AioBroker(
            queues[0],
            endpoint_url=endpoint,
            aws_access_key_id="test",
            aws_secret_access_key="test",
            use_task_id_for_deduplication=True,
            enable_batching=batching,
            batch_timeout=60,
        ).with_queues(
            *(
                AioQueue(name=name, is_fifo=name.endswith(".fifo"), wait_time_seconds=1)
                for name in queues
            )
        )

    return aio


async def _consume(worker: SQSBinding, count: int) -> None:
    receiver = Receiver(worker, run_startup=False, max_tasks_to_execute=count)
    await receiver.listen(Event())


@pytest.mark.parametrize("adapter", ("taskiq-sqs", "taskiq-aio-sqs"))
def test_sqs_routes_standard_and_fifo_tasks_and_acknowledges_delivery(
    adapter: str,
) -> None:
    endpoint = environ.get("PAPILIO_TEST_SQS_URL")
    if endpoint is None:
        pytest.skip("Set PAPILIO_TEST_SQS_URL to run the SQS integration test.")
    if find_spec(adapter.replace("-", "_")) is None:
        pytest.skip(f"This installation does not include {adapter}.")

    name = f"papilio-{uuid4().hex}"
    default, billing, fifo = f"{name}-default", f"{name}-billing", f"{name}.fifo"
    admin = partial(_request, endpoint)
    app = SQSApp(queue=default, broker_factory=_factory(endpoint, adapter))
    reports = SQSRouter()
    invoices = SQSRouter(queue=billing, group_id="billing")
    received: list[int] = []

    @reports.task
    async def report(value: int) -> int:
        received.append(value)
        return value

    @invoices.task
    async def invoice(value: int) -> None:
        received.append(value)

    @invoices.task(queue=fifo)
    async def retry(value: int) -> None:
        received.append(value)

    app.include_router(reports)
    app.include_router(invoices)

    async def verify() -> None:
        async with timeout(25):
            if adapter == "taskiq-aio-sqs":
                async with TaskGroup() as provisioning:
                    for queue in (default, billing):
                        provisioning.create_task(
                            to_thread(admin, "CreateQueue", QueueName=queue)
                        )
                    provisioning.create_task(
                        to_thread(
                            admin,
                            "CreateQueue",
                            QueueName=fifo,
                            Attributes={"FifoQueue": "true", "VisibilityTimeout": "1"},
                        )
                    )

            async with app.producer() as producer:
                job = await producer.send(report, value=1)
                assert_type(job, AsyncTaskiqTask[int])
                await producer.send(invoice, value=2)
                await producer.send(retry, value=3)

            fifo_url = (await to_thread(admin, "GetQueueUrl", QueueName=fifo))[
                "QueueUrl"
            ]
            delivery = await to_thread(
                admin,
                "ReceiveMessage",
                QueueUrl=fifo_url,
                AttributeNames=["All"],
                MessageSystemAttributeNames=["All"],
                WaitTimeSeconds=1,
            )
            [message] = delivery["Messages"]
            assert message["Attributes"]["MessageGroupId"] == "billing"

            combined = app.worker(queues=(default, billing))
            dedicated = app.worker(queues=fifo)
            assert set(combined.queue_names) == {default, billing}
            assert dedicated.queue_names == (fifo,)

            async with AsyncExitStack() as stack:
                for worker in (combined, dedicated):
                    worker.is_worker_process = True
                    await stack.enter_async_context(worker)
                async with TaskGroup() as listeners:
                    listeners.create_task(_consume(combined, 2))
                    listeners.create_task(_consume(dedicated, 1))

            assert sorted(received) == [1, 2, 3]
            counts = await to_thread(
                admin,
                "GetQueueAttributes",
                QueueUrl=fifo_url,
                AttributeNames=[
                    "ApproximateNumberOfMessages",
                    "ApproximateNumberOfMessagesNotVisible",
                ],
            )
            assert counts["Attributes"] == {
                "ApproximateNumberOfMessages": "0",
                "ApproximateNumberOfMessagesNotVisible": "0",
            }

    run(verify())


@pytest.mark.parametrize("adapter", ("taskiq-sqs", "taskiq-aio-sqs"))
def test_sqs_keeps_one_fifo_delivery_per_retry_and_schedules_both_queue_types(
    adapter: str,
) -> None:
    endpoint = environ.get("PAPILIO_TEST_SQS_URL")
    if endpoint is None:
        pytest.skip("Set PAPILIO_TEST_SQS_URL to verify SQS task declarations.")
    if find_spec(adapter.replace("-", "_")) is None:
        pytest.skip(f"This installation does not include {adapter}.")

    name = f"papilio-{uuid4().hex}"
    standard, fifo = f"{name}-standard", f"{name}.fifo"
    admin = partial(_request, endpoint)
    broker_factory = _factory(endpoint, adapter)

    def factory(queues: tuple[str, ...]) -> SQSBinding:
        return broker_factory(queues)

    app = SQSApp(queue=standard, broker_factory=factory)
    billing = SQSRouter()
    daily: TaskOptions = {
        "name": "billing.close_day",
        "schedule": Cron("* * * * *", offset="Asia/Tehran", schedule_id="daily"),
        "retry": Retry(2, on=(TimeoutError,)),
        "labels": {"feature": "billing", "level": 2},
    }
    executions: list[str] = []

    @billing.task(queue=fifo, group_id="billing", **daily)
    async def close_day() -> str:
        executions.append("daily")
        if executions.count("daily") < 3:
            raise TimeoutError("Billing is temporarily unavailable")
        return "closed"

    @billing.task(name="billing.refresh", schedule=Interval(300), retry=False)
    async def refresh() -> None:
        executions.append("refresh")

    app.include_router(billing)

    async def receive(url: str) -> list[dict[str, Any]]:
        response = await to_thread(
            admin,
            "ReceiveMessage",
            QueueUrl=url,
            MessageSystemAttributeNames=["All"],
            WaitTimeSeconds=3,
        )
        return cast("list[dict[str, Any]]", response.get("Messages", []))

    async def execute(
        receiver: Receiver, url: str, raw: dict[str, Any]
    ) -> TaskiqMessage:
        handle = cast(str, raw["ReceiptHandle"])
        body = cast(str, raw["Body"])
        payload = body.encode()

        async def ack() -> None:
            await to_thread(admin, "DeleteMessage", QueueUrl=url, ReceiptHandle=handle)

        message = receiver.broker.formatter.loads(payload)
        message.parse_labels()
        await receiver.callback(AckableMessage(data=payload, ack=ack), raise_err=True)
        return message

    async def verify() -> None:
        nonlocal broker_factory
        async with timeout(25):
            if adapter == "taskiq-aio-sqs":
                async with TaskGroup() as provisioning:
                    provisioning.create_task(
                        to_thread(admin, "CreateQueue", QueueName=standard)
                    )
                    provisioning.create_task(
                        to_thread(
                            admin,
                            "CreateQueue",
                            QueueName=fifo,
                            Attributes={"FifoQueue": "true"},
                        )
                    )

            async with app.producer() as producer:
                sent = await producer.send(close_day)
                assert_type(sent, AsyncTaskiqTask[str])

            fifo_url = cast(
                str, (await to_thread(admin, "GetQueueUrl", QueueName=fifo))["QueueUrl"]
            )
            standard_url = cast(
                str,
                (await to_thread(admin, "GetQueueUrl", QueueName=standard))["QueueUrl"],
            )
            # The worker and beat have batches enabled with a timeout longer than this test.
            broker_factory = _factory(endpoint, adapter, batching=True)
            backend = InmemoryResultBackend[str]()
            worker = app.worker().with_result_backend(backend)
            worker.is_worker_process = True
            worker.with_middlewares(SimpleRetryMiddleware(default_retry_label=True))
            receiver = Receiver(worker, max_async_tasks=4)
            scheduler = Scheduler(app.worker())

            async with worker:
                deduplication_ids: set[str] = set()
                for attempt in (0, 1, 2):
                    (raw,) = await receive(fifo_url)
                    attributes = cast("dict[str, str]", raw["Attributes"])
                    assert attributes["MessageGroupId"] == "billing"
                    deduplication_id = attributes["MessageDeduplicationId"]
                    assert deduplication_id not in deduplication_ids
                    deduplication_ids.add(deduplication_id)
                    message = await execute(receiver, fifo_url, raw)
                    assert message.task_id == sent.task_id
                    assert message.task_name == "billing.close_day"
                    assert message.labels[worker.queue_label] == fifo
                    assert message.labels["feature"] == "billing"
                    assert message.labels["level"] == 2
                    assert message.labels["max_retries"] == 3
                    assert message.labels.get("_retries", 0) == attempt
                    assert {
                        "schedule",
                        "schedule_id",
                        "types_of_exceptions",
                        "skip_batching",
                    }.isdisjoint(message.labels)
                    if attempt == 0:
                        async with app.producer() as producer:
                            duplicate = producer.kicker(close_day)
                            duplicate.with_task_id(sent.task_id).with_labels(_retries=1)
                            await duplicate.kiq()

                result = await backend.get_result(sent.task_id)
                assert result.raise_for_error().return_value == "closed"
                assert await receive(fifo_url) == []

                args = SchedulerArgs(scheduler, [], configure_logging=False)
                runtime = create_task(run_scheduler(args))
                try:
                    async with TaskGroup() as deliveries:
                        cron = deliveries.create_task(receive(fifo_url))
                        interval = deliveries.create_task(receive(standard_url))
                    (cron_raw,) = cron.result()
                    (interval_raw,) = interval.result()
                    scheduled = await execute(receiver, fifo_url, cron_raw)
                    assert scheduled.labels["schedule_id"] == "daily"
                    assert cron_raw["Attributes"]["MessageGroupId"] == "billing"
                    assert scheduled.labels[worker.queue_label] == fifo
                    recurring = await execute(receiver, standard_url, interval_raw)
                    assert recurring.labels[worker.queue_label] == standard
                    assert recurring.labels["retry_on_error"] is False
                finally:
                    runtime.cancel()
                    await runtime

        assert executions == ["daily", "daily", "daily", "daily", "refresh"]

    run(verify())
