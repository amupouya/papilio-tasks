from asyncio import Event, run, timeout
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from os import environ
from typing import assert_type, cast
from uuid import uuid4

import pytest
from dishka import Provider, Scope, make_async_container
from taskiq import TaskiqMessage
from taskiq.receiver import Receiver
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.rabbit import RabbitApp, RabbitRouter
from papilio_tasks.taskiq.dependencies.dishka import (
    FromDishka,
    TaskiqProvider,
    inject,
    setup_dishka,
)


@dataclass(frozen=True)
class _Request:
    message: TaskiqMessage


def test_rabbit_producer_sends_only_wire_arguments_to_a_dishka_worker() -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL to verify RabbitMQ delivery.")

    name = f"papilio-dishka-{uuid4().hex[:16]}"
    app = RabbitApp(url, exchange=name, queue=name)
    billing = RabbitRouter()
    handled: list[tuple[str, str, dict[str, object]]] = []

    def request(message: TaskiqMessage) -> _Request:
        return _Request(message)

    @billing.task
    @inject
    async def invoice(service: FromDishka[_Request], /, invoice_id: str) -> str:
        handled.append((service.message.task_id, invoice_id, service.message.kwargs))
        return invoice_id

    app.include_router(billing)

    async def verify() -> None:
        provider = Provider(scope=Scope.REQUEST)
        provider.provide(request)
        container = make_async_container(provider, TaskiqProvider())
        try:
            broker = setup_dishka(container, app.worker())
            broker.is_worker_process = True
            async with timeout(15), broker, app.producer() as producer:
                untyped_send = cast(Callable[..., Awaitable[object]], producer.send)
                with pytest.raises(TypeError, match="provided by the worker"):
                    await untyped_send(invoice, invoice_id="INV-42", service="extra")

                task = await producer.send(invoice, invoice_id="INV-42")
                assert_type(task, AsyncTaskiqTask[str])
                receiver = Receiver(
                    broker,
                    run_startup=False,
                    max_tasks_to_execute=1,
                    max_async_tasks=1,
                )
                await receiver.listen(Event())
                assert handled == [(task.task_id, "INV-42", {"invoice_id": "INV-42"})]
        finally:
            await container.close()

    run(verify())
