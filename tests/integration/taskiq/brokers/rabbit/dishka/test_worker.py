from asyncio import Event, run, timeout
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from os import environ
from typing import assert_type, cast
from uuid import uuid4

import pytest
from dishka import Provider, Scope, make_async_container
from taskiq import TaskiqMessage, TaskiqMiddleware
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.rabbit import RabbitApp, RabbitRouter
from papilio_tasks.taskiq.dependencies.dishka import (
    FromDishka,
    TaskiqProvider,
    inject,
    service_task,
    setup_dishka,
)
from papilio_tasks.taskiq.middlewares.retry import (
    RetryMiddleware,
    RetryPolicy,
    retry_with,
)


@dataclass(frozen=True)
class _Request:
    message: TaskiqMessage


def test_rabbit_producer_sends_only_the_service_methods_wire_arguments() -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL to verify RabbitMQ delivery.")

    name = f"papilio-dishka-{uuid4().hex[:16]}"
    app = RabbitApp(url, exchange=name, queue=name)
    billing = RabbitRouter()
    handled: list[tuple[str, str, dict[str, object]]] = []

    class BillingService:
        def __init__(self, message: TaskiqMessage) -> None:
            self.message = message

        async def issue(self, invoice_id: str, *, tag: str = "bill") -> str:
            handled.append((self.message.task_id, tag, self.message.kwargs))
            return invoice_id

    def request(message: TaskiqMessage) -> BillingService:
        return BillingService(message)

    issue = service_task(BillingService, BillingService.issue)
    invoice = billing.task(issue, name="billing.issue")
    app.include_router(billing)

    async def verify() -> None:
        provider = Provider(scope=Scope.REQUEST)
        provider.provide(request)
        container = make_async_container(provider, TaskiqProvider())
        try:
            broker = setup_dishka(container, app.create_broker())
            broker.is_worker_process = True
            async with timeout(15), broker, app.producer() as producer:
                untyped_send = cast(Callable[..., Awaitable[object]], producer.send)
                with pytest.raises(TypeError, match="provided by the worker"):
                    await untyped_send(invoice, invoice_id="INV-42", self="extra")

                task = await producer.send(invoice, invoice_id="INV-42")
                assert_type(task, AsyncTaskiqTask[str])
                receiver = Receiver(
                    broker,
                    run_startup=False,
                    max_tasks_to_execute=1,
                    max_async_tasks=1,
                )
                await receiver.listen(Event())
                assert handled == [(task.task_id, "bill", {"invoice_id": "INV-42"})]
        finally:
            await container.close()

    run(verify())


def test_rabbit_retry_releases_the_dishka_request_before_republication() -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL to verify RabbitMQ delivery.")

    name = f"papilio-dishka-retry-{uuid4().hex[:16]}"
    app = RabbitApp(url, exchange=name, queue=name)
    billing = RabbitRouter()
    attempts: list[_Request] = []
    failures: list[BaseException | None] = []
    events: list[str] = []

    async def request(
        message: TaskiqMessage,
    ) -> AsyncGenerator[_Request, BaseException | None]:
        events.append("request opened")
        failure = yield _Request(message)
        failures.append(failure)
        events.append("request closed")

    @billing.task
    @retry_with(RetryPolicy(max_retries=1, exceptions=(TimeoutError,)))
    @inject
    async def invoice(service: FromDishka[_Request], /, invoice_id: str) -> str:
        attempts.append(service)
        if len(attempts) == 1:
            raise TimeoutError("Invoice service timed out")
        return invoice_id

    class ObserveRetry(TaskiqMiddleware):
        def pre_send(self, message: TaskiqMessage) -> TaskiqMessage:
            events.append("retry sending")
            return message

    app.include_router(billing)

    async def verify() -> None:
        provider = Provider(scope=Scope.REQUEST)
        provider.provide(request)
        container = make_async_container(provider, TaskiqProvider())
        backend = InmemoryResultBackend[str]()
        worker = app.create_broker().with_result_backend(backend)
        worker.with_middlewares(ObserveRetry(), RetryMiddleware())
        setup_dishka(container, worker)
        worker.is_worker_process = True
        try:
            async with timeout(15), worker, app.producer() as producer:
                task = await producer.send(invoice, invoice_id="INV-42")
                receiver = Receiver(
                    worker,
                    run_startup=False,
                    max_tasks_to_execute=2,
                    max_async_tasks=1,
                )
                await receiver.listen(Event())
                result = await backend.get_result(task.task_id)
                assert result.return_value == "INV-42"

            first, second = attempts
            assert first is not second
            assert first.message.task_id == second.message.task_id == task.task_id
            assert events == [
                "request opened",
                "request closed",
                "retry sending",
                "request opened",
                "request closed",
            ]
            first_error, second_error = failures
            assert isinstance(first_error, TimeoutError)
            assert second_error is None
        finally:
            await container.close()

    run(verify())
