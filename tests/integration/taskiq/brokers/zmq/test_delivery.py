from asyncio import TaskGroup, run, timeout
from contextlib import aclosing
from typing import assert_type

import pytest
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask
from zmq import LAST_ENDPOINT, ZMQError

from papilio_tasks.taskiq import Retry
from papilio_tasks.taskiq.brokers.zmq import ZeroMQApp, ZeroMQBroker, ZeroMQRouter


def test_zeromq_waits_for_the_worker_and_delivers_modular_tasks() -> None:
    brokers: list[ZeroMQBroker] = []
    received: list[str] = []
    endpoint = "tcp://127.0.0.1:*"

    def factory() -> ZeroMQBroker:
        broker = ZeroMQBroker(zmq_pub_host="tcp://127.0.0.1:*", zmq_sub_host=endpoint)
        brokers.append(broker)
        return broker

    app = ZeroMQApp(broker_factory=factory)
    billing = ZeroMQRouter()
    reports = ZeroMQRouter()

    @billing.task(name="billing.invoice", retry=Retry(1), labels={"feature": "billing"})
    async def invoice(invoice_id: str) -> str:
        received.append(invoice_id)
        return invoice_id

    @reports.task
    def report(rows: int) -> int:
        received.append(str(rows))
        return rows

    app.include_router(billing)
    app.include_router(reports)
    assert not brokers
    payload = "invoice-" + "x" * 250

    async def verify() -> None:
        nonlocal endpoint
        async with timeout(10), app.producer() as producer:
            with pytest.raises(TimeoutError):
                await producer.wait_for_worker(timeout=0.01)

            publisher = brokers[0]
            endpoint = publisher.socket.getsockopt_string(LAST_ENDPOINT)
            worker = app.create_broker()
            receiver = Receiver(worker, max_async_tasks=1)

            async def consume() -> None:
                async with aclosing(worker.listen()) as deliveries:
                    invoice_message = await anext(deliveries)
                    message = worker.formatter.loads(invoice_message)
                    message.parse_labels()
                    assert message.task_name == "billing.invoice"
                    assert message.labels["feature"] == "billing"
                    assert message.labels["max_retries"] == 2
                    assert "types_of_exceptions" not in message.labels
                    await receiver.callback(invoice_message, raise_err=True)
                    report_message = await anext(deliveries)
                    await receiver.callback(report_message, raise_err=True)

            async with worker, TaskGroup() as listeners:
                listeners.create_task(consume())
                await producer.wait_for_worker()
                first = await producer.send(invoice, invoice_id=payload)
                second = await producer.send(report, rows=42)
                assert_type(first, AsyncTaskiqTask[str])
                assert_type(second, AsyncTaskiqTask[int])

        assert received == [payload, "42"]
        assert len(brokers) == 2
        assert all(broker.socket.closed and broker.context.closed for broker in brokers)

    run(verify())


def test_zeromq_cleans_up_after_a_bind_failure() -> None:
    async def verify() -> None:
        first = ZeroMQBroker(zmq_pub_host="tcp://127.0.0.1:*")
        async with timeout(10), first:
            endpoint = first.socket.getsockopt_string(LAST_ENDPOINT)
            second = ZeroMQBroker(zmq_pub_host=endpoint)
            with pytest.raises(ZMQError):
                await second.startup()
            assert second.socket.closed and second.context.closed

        assert first.socket.closed and first.context.closed
        # The publisher releases the endpoint for the next process.
        async with ZeroMQBroker(zmq_pub_host=endpoint):
            pass

    run(verify())
