from asyncio import run, timeout
from contextlib import aclosing
from dataclasses import dataclass
from logging import INFO
from os import environ
from uuid import uuid4

import pytest
from taskiq import BrokerMessage, TaskiqMessage, TaskiqMiddleware
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.receiver import Receiver

from papilio_tasks.taskiq import Retry
from papilio_tasks.taskiq.brokers.rabbit import (
    AioPikaBroker,
    Exchange,
    Queue,
    RabbitApp,
    RabbitRouter,
)
from papilio_tasks.taskiq.middlewares import (
    SimpleRetryMiddleware,
    TaskLoggingMiddleware,
)


@dataclass(frozen=True, slots=True)
class Invoice:
    number: str


@pytest.mark.parametrize("handoff", ("transport", "post_send"))
def test_retry_keeps_the_correct_result_when_publication_raises(
    handoff: str, caplog: pytest.LogCaptureFixture
) -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL to verify RabbitMQ retry delivery.")

    name = f"papilio-retry-{uuid4().hex[:16]}"
    attempts: list[str] = []
    publications: list[str] = []

    class ObserveTransport(AioPikaBroker):
        async def kick(self, message: BrokerMessage) -> None:
            await super().kick(message)
            if "_retries" in message.labels:
                publications.append(message.task_id)
                if handoff == "transport":
                    raise ConnectionError("Confirmation was lost")

    class FailAfterSend(TaskiqMiddleware):
        def post_send(self, message: TaskiqMessage) -> None:
            if handoff == "post_send" and "_retries" in message.labels:
                raise RuntimeError("The post-send hook failed")

    def factory(url: str, exchange: Exchange, queues: list[Queue]) -> AioPikaBroker:
        return ObserveTransport(url, exchange=exchange, task_queues=queues)

    router = RabbitRouter(queue=name)

    @router.task(name="billing.invoice", retry=Retry(max_retries=1, on=(TimeoutError,)))
    async def invoice(payload: Invoice) -> str:
        attempts.append(payload.number)
        if len(attempts) == 1:
            raise TimeoutError("Original execution failure")
        if handoff == "post_send":
            raise TimeoutError("Final execution failure")
        return payload.number

    app = RabbitApp(url, exchange=name, queue=name, broker_factory=factory)
    app.include_router(router)
    backend = InmemoryResultBackend[str]()
    worker = app.create_broker().with_result_backend(backend)
    log_name = "papilio_tasks.taskiq.tasks"
    retry_log_name = "papilio_tasks.taskiq.retries"
    caplog.set_level(INFO, logger=log_name)
    caplog.set_level(INFO, logger=retry_log_name)
    worker.with_middlewares(
        SimpleRetryMiddleware(), FailAfterSend(), TaskLoggingMiddleware()
    )
    worker.is_worker_process = True

    async def verify() -> None:
        async with timeout(12), worker, aclosing(worker.listen()) as deliveries:
            async with app.producer() as producer:
                job = await producer.send(invoice, Invoice("INV-42"))
            receiver = Receiver(worker)
            await receiver.callback(await anext(deliveries), raise_err=True)
            if handoff == "transport":
                original = await backend.get_result(job.task_id)
                with pytest.raises(TimeoutError, match="Original execution failure"):
                    original.raise_for_error()
            else:
                assert not await backend.is_result_ready(job.task_id)

            await receiver.callback(await anext(deliveries), raise_err=True)
            final = await backend.get_result(job.task_id)
            if handoff == "post_send":
                with pytest.raises(TimeoutError, match="Final execution failure"):
                    final.raise_for_error()
            else:
                assert final.raise_for_error().return_value == "INV-42"
            assert publications == [job.task_id]
            assert attempts == ["INV-42", "INV-42"]
            logs = [record for record in caplog.records if record.name == log_name]
            outcomes = (
                ["failed", "succeeded"]
                if handoff == "transport"
                else ["result_skipped", "failed"]
            )
            assert [vars(log)["task_outcome"] for log in logs] == outcomes
            assert [vars(log)["task_retry_count"] for log in logs] == [0, 1]
            assert [vars(log)["task_id"] for log in logs] == [job.task_id] * 2
            assert all("INV-42" not in log.getMessage() for log in logs)
            handoffs = [log for log in caplog.records if log.name == retry_log_name]
            assert len(handoffs) == 1
            record = handoffs[0]
            fields = vars(record)
            expected = "unconfirmed" if handoff == "transport" else "confirmed"
            error_type = "ConnectionError" if handoff == "transport" else "RuntimeError"
            assert fields["task_id"] == job.task_id
            assert fields["task_name"] == "billing.invoice"
            assert fields["task_retry_count"] == 1
            assert fields["retry_phase"] == "publish"
            assert fields["retry_outcome"] == expected
            assert fields["retry_error_type"] == error_type
            assert record.exc_info is None
            assert "INV-42" not in record.getMessage()

    run(verify())
