from asyncio import Event, TaskGroup, run, timeout, to_thread
from collections.abc import Callable
from contextlib import AsyncExitStack
from functools import partial
from importlib.util import find_spec
from json import dumps, load
from os import environ
from typing import Any, assert_type, cast
from urllib.request import Request, urlopen
from uuid import uuid4

import pytest
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.sqs import SQSApp, SQSRouter
from papilio_tasks.taskiq.brokers.sqs._binding import SQSBinding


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
        return cast(dict[str, Any], load(response))


def _factory(endpoint: str, adapter: str) -> Callable[[tuple[str, ...]], SQSBinding]:
    if adapter == "taskiq-sqs":
        from papilio_tasks.taskiq.brokers.sqs.capo import SQSBroker, SQSQueue

        def capo(queues: tuple[str, ...]) -> SQSBinding:
            return SQSBroker(
                tuple(
                    SQSQueue(
                        name=name,
                        wait_time_seconds=1,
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
